# facility_manager

> [!abstract] Role
> The facilities one session is bound to, each with its own state. A leaf module (strict mypy): it holds state and answers which facility is which, and knows nothing of tools, ssh or Globus. The picture it belongs to: [[Several facilities at once]].

- **`FacilityContext`** — everything hpc-bridge knows of ONE bound facility: the `facility` object and the catalog entry it was built from (`bound_entry`), its endpoint `state`, its `shapes` and their blocks, its `tasks`, the choices made for it (`compute_choice`, `env_spec`), what its stops and re-binds left (`ssh_left`, `left_blocks`), the node jobs of blocks the session moved on from (`leaving`, `ending`: [[counterpart_driver]] `end_switched`), its background loops' records (`batches`, `campaigns`), the scheduler reads its waits share (`wait_reads`, [[waits]]), its `lock`, and its call guard (`calls_in_flight`, `rebind_waiting`; [[sched_channel]]). Compared by identity: two bindings of one machine are two.
  - `key` — the facility's one name for envelopes, spend and `facility=`: the bound entry's catalog id, else the startup pin's (`pinned_machine`), else the facility's own name, else its endpoint id.
  - `names` — every name it answers to (its key, the name the user typed, the entry's subject, and the facility's own id where a route has one of its own: `anvil-personal` also answers to `anvil`).
  - `implicit` — nothing chose it: the local default a server holds before the first connect.
- **`FacilityManager`** — the session's contexts in the order they were bound. `bind` adds one, `find(name)` answers the one a call names (by key first; by another name only when exactly one answers to it), `drop` takes one out, and `default` is the last one the server's first client connected. Its clients share the contexts ([[context]] `ClientCtx`): `start()` is where another client starts (the start-up facility, or an empty local default of its own), and `leave(context)` takes out such an empty default once its client has connected or gone. A name that is not connected raises **`UnknownFacility`**, whose words are the tool's error: nothing ran, what is connected, and the call to make. A call whose id is on another facility than the one it names raises **`OtherFacility`**: nothing ran, and where the id is.
- **`Pin`** — what `HPC_BRIDGE_MACHINE` resolved to at the start ([[binding]] `make_facility` fills `FacilityManager.pin`): the variable's value, the ONE route's entry, where its default terms came from, the personal route it points at, and the route as every client's first choice (`FacilityManager.pinned_route`). `None`: no pin, or one that failed.

## See also
[[Several facilities at once]] · [[context]] · [[core]] · [[connect]] · [[sched_channel]]
