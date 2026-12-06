# credentials.py

> [!abstract] Role
> Builds a **least-privilege `storage.db`** from the user's existing Globus login — the trimmed credential shipped to a remote login node so the endpoint daemon can `start` non-interactively.

## What it does

**`build_minimal_storage_db(src, dst, namespace)`** copies *only* the records for the two required resource servers — Globus Compute (`funcx_service`) and Globus Auth (`auth.globus.org`) — with their refresh tokens, from the user's `storage.db` into a fresh db. The resource-server names (`_required_resource_servers`) and required scopes (`_required_scopes`) are resolved from the SDK, not hardcoded.

It raises `MissingCredentials` when a required token is absent, has no refresh token, or is **under-scoped**.

`_required_scopes` is also the scope set the **in-terminal login** requests ([[login]] `required_scopes` — the minimum consent, with refresh tokens), so what the login stores is exactly what this module trims and what the remote daemon can refresh; the `connect_facility` login gate normally catches a missing/under-scoped credential *before* seeding is attempted.

> [!warning] The `manage_projects` check
> A plain SDK `Client` login carries only `openid` on `auth.globus.org`, not `manage_projects`. A remote manager registers `manage_projects` as a hard requirement and dies (interactive login in a daemon) without it. This module verifies scope adequacy **locally**, before shipping, with a clear remediation. The conceptual rationale is in [[Credential seeding]].

## See also
[[Credential seeding]] · [[facility-remote]] · [[login]]
