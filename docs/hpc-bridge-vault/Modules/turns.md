# turns

> [!abstract] Role
> Who works on a facility's shapes, one call at a time, without holding the facility's lock. One `Turns` a facility (`FacilityContext.turns`, beside its `lock`). A leaf module (strict mypy); `tests/test_turns.py`.

**Why.** `app.lock` was held for a whole bring-up: the endpoint's start, its status, and the check that a worker answers. That takes from seconds to minutes. Everything else on the facility waited behind it, a result read and a free login command too, and fifty calls on a block that was starting sent their checks one after another.

**The rule now:** the lock guards a facility's state and is held for moments. **Nothing that a network, a login node or a worker answers is awaited under it.** `test_turns.py` reads the source and fails for a call that does.

| Asked for | By | It holds |
|---|---|---|
| `one(shape)` | what brings the shape up, puts work on its block, or takes the block away: [[bring_up]], [[commands]], a batch's rows ([[work_queue]] `_admitting`), a stop | the shape's turn, and the lock |
| `aside(shape)` | the call that has the turn, while it waits for something outside | the turn alone; the lock again after |
| `every()` | a teardown ([[stopping]]), a connect ([[connect]], through [[sched_channel]] `rebind_lock`), [[earlier]] `stop_cold` | all the turns, and the lock |
| `endpoint(shape)` | the start or repair of the endpoint, which all the shapes share ([[warmth]]) | a turn of its own, taken inside a shape's, with the lock let go |
| `app.lock` alone | a result read, a campaign's rows (its pool is its own), a read of the scheduler on a login shape that is up | the lock |

- **A turn is always asked for before the lock**, never while holding it, so two calls cannot wait for each other. `every` takes the turns in one fixed order.
- **What a call finds when it comes back from `aside` is what it left**: whatever could change its runtime or its terms needs the turn it has. Two things do not, and are read again: whether **the user's yes still stands** (a result read may find the block gone, so no check, which could start a billed block, is sent before [[warmth]] `_may_bill` has looked. The runner first looks at the service for an earlier check, `look_first`, and `_may_bill` is read after that, with no wait before the send), and **which endpoint is bound** (another shape's call may have read the end of a repair).
- **One check for all who wait (single flight).** A look that ended while a call waited for its turn is that call's look too: `asked_at` says when the call asked, and [[warmth]] `_looked_while_waiting` compares. No task or future is shared, so a caller that is cancelled takes nothing from the others: the next one in line goes on. A yes clears the look, and so does a change of the block's terms (it was at another block). So does whatever makes the next call check again (`_void_warm`: the host slept, a command was lost), since the call that waited is that next call. And a look that found the shape up is not taken once its runner is to be rebuilt (a new Globus login).
- **A repair waits for the other shape.** An environment repair restarts the endpoint, so it is put off while another call is at work on another shape (`at_work_beside`, `_work_on_the_endpoint`); the next look does it. A connect has every turn itself, and repairs at once.
- **`until`** is for a caller with a deadline (a stop): `NotYet` says that the turn, or the lock after it, did not come in time, and the caller holds neither. A turn that is free is given even past `until`; one let go of a moment ago, with another call in line, is not.
- **`free(shape)`** answers without waiting: nobody has the turn or the lock, so until its next await the caller has the shape to itself.

## See also
[[warmth]] · [[facility_manager]] · [[bring_up]] · [[commands]] · [[stopping]] · [[connect]] · [[Several facilities at once]]
