# MEP & templated endpoints

> [!abstract] In one line
> One endpoint = a **manager daemon** on the login node plus a **Jinja config template** rendered *per task* into a User Endpoint Process. A facility's endpoint starts scheduler blocks that way; the endpoint hpc-bridge stands up itself serves only the login node.

## What it is

The endpoint hpc-bridge *stands up* is a Globus Compute **v4 Multi-User Endpoint (MEP)** run in *personal / single-user* mode. "Multi-user" here names the **manager + templated-UEP** architecture — *not* identity mapping. (The *other* sense — a manager the **facility** runs in true multi-user mode with identity mapping, which hpc-bridge *consumes* with zero SSH — is [[facility-mep]]; the architecture below is the same, only who owns the manager and the template differs. One registry entry can offer both, as two **routes** into the same facility: `facility`, the facility's endpoint, and `personal`, the endpoint below stood up over SSH — [[Facility routes]].)

- **Manager** — a detached daemon on one login node. Its `config.yaml` is **engine-free** (just `display_name`, `amqp_port`). It registers with Globus and listens on AMQP.
- **UEP (User Endpoint Process)** — forked by the manager *per task*. Its engine + provider come from `user_config_template.yaml.j2`, rendered from the `user_endpoint_config` dict the task carries.
- **Provider** — on a facility endpoint, `SlurmProvider` or `PBSProProvider` submits a block, and a Parsl worker on the compute node connects back. On a personal endpoint the only provider is `LocalProvider`, on the login node: compute there is a scheduler job of hpc-bridge's own ([[counterpart_driver]]).

```mermaid
flowchart TD
  T["task + user_endpoint_config"] --> M["Manager daemon<br/>config.yaml (engine-free)"]
  M -- "fork + render template" --> U["UEP<br/>user_config_template.yaml.j2"]
  U -- "personal: LocalProvider" --> L[Login-node worker]
  U -. "facility: SlurmProvider / PBSProProvider" .-> W[Block on compute node]
```

> [!warning] On a facility MEP, nothing of ours can cancel the block
> The block belongs to the facility's UEP, and the Globus SDK has no foreign-endpoint cancel, so `stop_endpoint` and the `teardown_endpoint` detach issue **no cancel**: the block bills until the facility's `max_idletime` or its walltime. What they can do is say so — the block's scheduler job, the latest it can bill until, and the user's own `scancel`/`qdel` ([#178](https://github.com/globus-labs/hpc-bridge/issues/178); [[Cost control]]). A task still queued there (a check that never got an answer counts) keeps the facility starting blocks for it, and a check sent after a stop is such a task.

## Shapes: one endpoint, many configs

`user_endpoint_config` is a named bag of template vars: a **shape** ([[shapes]]). `shape="login"` renders a `LocalProvider` (a free process on the login node, also the no-SSH discovery channel). `shape="compute"` asks for a scheduler block. On a personal endpoint the template is the login one only (`_LOGIN_TEMPLATE`, [[facility-remote]]): the compute shape's values size the job [[counterpart_driver]] submits, and the job runs the site setup from the registry entry. A config that asks that template for a compute block, as an older hpc-bridge sends, is refused with the advice to upgrade. A facility MEP serves **only** `compute` (its schema rejects the `LocalProvider` login shape): see [[Resource shapes & the spend floor]]. That is why a facility route is compute only (no Jobs, swarms or free login commands; campaigns drain-only), what `list_facilities` says it `can` do is read from these shapes, and every limit it meets names the facility's personal route, where it has one.

## How it shows up in the code

- The template + default vars: `SlurmFacility.config_template()` ([[facility-remote]]); a `MEPFacility` returns only the defaults — the facility owns the template ([[facility-mep]]).
- The manager + UEP config written at provision: `SlurmFacility.provision()` ([[facility-remote]]).
- The shape → vars mapping: `shape_config()` ([[shapes]]).

> [!warning] `config.yaml` must be engine-free
> `gce start` runs an *EndpointManager*; if the engine is in `config.yaml` it fails — the engine must live in the UEP template (the v4 manager+template model). `configure` also forces `--multi-user false`; the default auto-selects an identity-mapping MEP from POSIX capabilities.

> [!warning] Branch on booleans in a template, never a string compare
> The manager runs `user_opts` through `_sanitize_user_json`, which `json.dumps`'s every *string* (so `"SlurmProvider"` arrives as `'"SlurmProvider"'`). A `{% if provider_type == 'SlurmProvider' %}` then silently fails and drops the whole block. Booleans pass through untouched. hpc-bridge's own template no longer branches; a facility's, or one an older hpc-bridge wrote, may branch on the `compute` bool ([[shapes]]; [#5](https://github.com/globus-labs/hpc-bridge/issues/5)).

> [!note] `run_in_sandbox: true` — and why it's safe
> The engine sets `run_in_sandbox: true`: ShellFunctions expect a sandbox, and without it every task logs *"Task sandboxing will not work due to endpoint misconfiguration."* Sandboxing runs each task in `tasks_working_dir/<TASK_UUID>` — harmless here because the [[Session continuity|session shim]] immediately `cd`s to an absolute `<scratch>/sessions/<id>` path, overriding the sandbox landing dir. The config is written at `configure` time, so a flip only takes effect on a **freshly bootstrapped** endpoint, not a reused one.

## See also
[[Resource shapes & the spend floor]] · [[shapes]] · [[facility-remote]] · [[facility-mep]] · [[Standing up the endpoint]] · [[Two-channel architecture]] · [[Endpoint reuse and MEP integration]]
