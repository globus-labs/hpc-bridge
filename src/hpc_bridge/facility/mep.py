from __future__ import annotations

import asyncio
import dataclasses
import sys
from typing import Any

from ..login import LOGIN_EXPIRED, LoginNeededError, login_expired
from ..models import AllocationUnits
from ..profile import Profile
from ..shapes import FACILITY_ENDPOINT_SHAPES
from .base import EndpointHandle, endpoint_metadata

# Tokens a MEP entry's env_setup (→ worker_init) may carry; resolved at attach from the facility's
# published metadata / this client. `{gce_version}` = the facility endpoint's own version (a worker
# pool at the CLIENT's SDK version is the skew that fails every job — globus1, 2026-08); `{python_version}`
# = this client's major.minor (the task function is dill-serialised by this interpreter).
GCE_VERSION_TOKEN = "{gce_version}"
PYTHON_VERSION_TOKEN = "{python_version}"
# Keys the SERVER reads from a shape's user_endpoint_config (shape discriminators): never dropped from the
# runtime dict by a facility's schema filter; stripped only at dispatch (`dispatch_uec`).
INTERNAL_KEYS = frozenset({"compute"})
# The worker_init a `match` entry (worker_env) sends when there is no globus-compute-endpoint version to pin: the
# facility's own default worker_init would float parsl, so the worker refuses to start instead
_NO_GCE_REFUSAL = ('echo "hpc-bridge: the globus-compute-endpoint version this facility endpoint runs is unknown, so '
                   'its worker cannot be matched: this worker will not start" >&2; exit 1')


def _same_version(a: str, b: str) -> bool:
    """`4.16` == `4.16.0` == `v4.16.0 `: compare the numeric release parts, trailing zeros ignored."""
    def norm(v: str) -> tuple:
        parts = v.strip().lstrip("vV").split(".")
        out = [int(p) if p.isdecimal() else p for p in parts]
        while out and out[-1] == 0:
            out.pop()
        return tuple(out)
    return norm(a) == norm(b)


def template_idle_s(template: object, wire: dict, endpoint_version: object = None) -> int | None:
    """The block idle-release window a facility's published UEP template renders for the config `wire` it is sent
    by hpc-bridge (so with the runtime its SDK sends, `template_render.client_runtime`, as an endpoint of
    `endpoint_version` passes it) — the engine's `job_status_kwargs.max_idletime`, where parsl reads it — in seconds;
    None where it sets none, cannot be read, or does not render for that config. Feeds the session meter's idle window
    and the agent-facing "idle-releases after …" text, which must be the facility's number or say it is unknown
    (review 2026-09-05 #6a)."""
    from .. import handoff, template_render

    if not isinstance(template, str):
        return None
    try:
        val = handoff.read(template_render.render(template, dict(wire), runtime=template_render.client_runtime(),
                                                  endpoint_version=endpoint_version), "max_idletime", None)
    except template_render.TemplateUnread:
        return None
    return int(val) if isinstance(val, int | float) and not isinstance(val, bool) and val >= 1 else None


class MEPFacility:
    """A facility-run **multi-user** Globus Compute endpoint (MEP), consumed with ZERO SSH.

    Unlike ``SlurmFacility`` (which SSHes in to stand up a *personal* manager) the facility already
    runs the manager, owns the UEP template, and maps our Globus identity to a local account. We only
    dispatch a ``user_endpoint_config`` to its UUID over AMQP. Consequences, all load-bearing:

    - ``provision`` does no work — no SSH, no ``configure``/``start``. It hands back the catalogued
      UUID with ``reused=True`` (there was never anything to bootstrap; the connect result reports a
      zero-SSH attach).
    - There is **no login shape**. A facility MEP rejects ``LocalProvider`` / ``compute: false`` (its
      forked UEPs run in ``system.slice`` with no memory cgroup, so an unbounded LocalProvider task on
      the controller node is refused). This facility is compute-only; the server must never request
      the ``login`` shape against it. Low-latency comes from a warm block (``init_blocks: 1``), not a
      free login node.
    - We do **not** own the template, so ``config_template`` returns only the compute-shape
      ``user_endpoint_config`` defaults (partition / walltime / worker_init / …); the template slot is
      unused (``_shape_runtime`` reads element ``[1]`` only).
    - ``manager_online`` is a best-effort web check. The authoritative warmth signal for a MEP is the
      dispatch **canary** (a worker answers), so a status-API hiccup — or a foreign-endpoint read we
      aren't authorized for — degrades to ``True`` rather than falsely stranding us as 'provisioning'.
    """

    # Capabilities the server reads via getattr (the same style as `bootstrap`/`teardown`/
    # `scratch_root` on other facilities). No login shape exists on a MEP, and the server DERIVES the
    # rest from that one fact: no login shape ⇒ no scancel-over-login release channel ⇒ stop is
    # draining-only, teardown is a no-op, and every shape is billed. What a facility route can do (list_facilities'
    # `can`) is read from the same shapes (catalog.entry.route_can).
    supported_shapes: tuple[str, ...] = FACILITY_ENDPOINT_SHAPES

    def __init__(
        self,
        endpoint_id: str,
        name: str,
        user_opts: dict,
        *,
        scratch_root: str = "$HOME/.hpc-bridge",
        account_required: bool = False,
        max_idletime_s: int | None = None,
        scheduler: str = "slurm",
        client_factory=None,
    ) -> None:
        self.endpoint_id = endpoint_id
        self.name = name
        # The compute-shape user_endpoint_config defaults (from the catalog entry). worker_init is
        # passed through verbatim — a MEP runs it as the *mapped* local user, so it must be shell-
        # resolvable there (``$HOME``/``$USER``), never client-side ``{user}``/``{venv}`` templating,
        # which we can't resolve (the local account is the facility's identity-mapping secret).
        # Empty/None values are dropped: the manager json.dumps's every string, so an ``account: ""``
        # arrives as the two-char string ``""`` — truthy in the template — and sbatch rejects an
        # empty --account.
        self._user_opts = {k: v for k, v in user_opts.items() if v not in (None, "")}
        # Session-shell root: worker-side form ($HOME/…), expanded by the mapped user's shell.
        self.scratch_root = scratch_root
        self.account_required = account_required
        self.max_idletime_s = max_idletime_s  # the FACILITY's idle-release (its template), if known
        # The facility's batch scheduler (entry.compute.scheduler): not for the template (the facility owns it) but for
        # the commands a stop hands the USER to end the block it cannot cancel — scancel or qdel (#178).
        self.scheduler = scheduler
        self._client_factory = client_factory or self._default_client
        # The facility's published template contract, read once at attach (`load_template`): the JSON
        # schema its manager validates `user_endpoint_config` against (Anvil's rejects unknown keys —
        # our `interface`/`compute` would fail every submit), its endpoint version, its display name.
        self.schema: dict | None = None
        self.template_text: str | None = None  # the published UEP template (load_template), when it was read
        # The last read found no Globus login stored: the template is unread, not unreadable (`takes_size_key`).
        self.unread_for_login = False
        self.endpoint_version: str | None = None
        self.display_name: str | None = None
        self.template_notes: list[str] = []
        self.worker_version: str = "manager"  # what {gce_version} resolves to (entry.compute.worker_version)
        # hpc-bridge key -> the facility template's own name for it (entry.compute.key_map; NeSI: account ->
        # ACCOUNT_ID). Applied ONLY at the wire (`dispatch_uec`): the runtime dict keeps hpc-bridge's names,
        # because the server writes the user's confirmed `account`/`partition` into it AFTER construction
        # (warmth._apply_account / _apply_partition) and the account floor reads `account` from it.
        self.key_map: dict[str, str] = {}
        self.worker_env = None  # entry.compute.worker_env: the worker strategy + the version it was proven with
        self.verification = None  # entry.verification: what the facility looked like when the entry was proven live
        self.live_fingerprint: dict | None = None  # the same, read from the facility's metadata at attach
        # What the registry entry knows of each partition (models.PartitionShape): a request is validated against it;
        # the facility's template still decides how a block is sized (hpc_bridge.resources).
        self.partitions: tuple = ()
        # The registry's quick-start queue by the block's partition (catalog `Defaults.quick_partition`): the terms
        # point at it for a short test, where this facility takes a partition (hpc_bridge.queues).
        self.quick_partition: dict[str, str] = {}
        # The registry's allocation unit in Slurm's billing (catalog `Defaults.allocation_units`): the terms quote a
        # block's cost in it (hpc_bridge.terms). None: billing units.
        self.allocation_units: AllocationUnits | None = None
        # How its compute nodes reach the stewards' exchange (catalog `Compute.node_exchange`: direct | proxy | none;
        # None unknown, which means try) and the proxy a steward's own traffic takes (`node_proxy`):
        # hpc_bridge.stewards.
        self.node_exchange: str | None = None
        self.node_proxy: str | None = None
        # Whether its compute blocks ask their partition's block memory (`with_block_memory`, D1 of PR #383): only with
        # stewards on — the binding sets it from the server's flag (stewards.bind_facility).
        self.block_memory = False

    def block_size(self, uec: dict, *, consumer: bool = False) -> Any:
        """What a block of the compute config `uec` holds here, read from what this facility RECEIVES (`dispatch_uec`,
        its key_map undone) as its template renders it (`_rendered_size`): a slice only where the template renders
        `exclusive` false, on a partition the registry knows hands out slices (hpc_bridge.resources). `consumer`: a
        handoff's consumer submits it, from a runtime hpc-bridge cannot see — rendered with no client runtime, and
        sent as it is (no block memory). Otherwise with the partition's block memory where it applies
        (`with_block_memory`), as `dispatch_uec` sends it."""
        return self._block_size(uec if consumer else self.with_block_memory(uec), consumer=consumer)

    def with_block_memory(self, uec: dict) -> dict:
        """`uec` with the partition's block memory (resources.with_block_memory: Delta's 2000 MB, as this template's
        whole GB) where, with stewards on (`block_memory`), a compute block asks no memory, its cores' default is less
        and its rate is shown the same — the terms (`block_size`) and the wire (`dispatch_uec`) read the same config.
        Unchanged otherwise (a new dict only where it adds the memory)."""
        from .. import resources, stewards

        if (not stewards.mem_on(self, uec) or not uec.get("compute") or uec.get(resources.MEM) is not None
                or not self.takes_size_key(resources.MEM)):
            return uec
        shape = resources.shape_of(self.partitions, uec.get("partition"))
        if shape is None or not shape.block_memory_mb:
            return uec
        size = self._block_size(uec)
        got = resources.with_block_memory(size, shape, self.scheduler or "slurm", whole=True)
        return uec if got is size else {**uec, resources.MEM: got.send_mem}

    def _block_size(self, uec: dict, *, consumer: bool = False) -> Any:
        from .. import resources

        back = {dst: src for src, dst in self.key_map.items()}
        # what is sent BEFORE the cores are raised to the memory's share: `effective` raises them by the same rule
        # (resources.cores_for_memory) and says from what
        sent = {back.get(k, k): v for k, v in self._wire(dict(uec), cover=False).items()}
        shape = resources.shape_of(self.partitions, sent.get("partition"))
        size, takes, why, cpus = self._rendered_size(uec, sent, consumer=consumer)
        got = resources.effective(size, shape, channel="mep", takes=takes, scheduler=self.scheduler)
        got = dataclasses.replace(got, usable_cpus=cpus)
        return dataclasses.replace(got, why_whole=why) if why and got.whole_node is None else got

    def _rendered_size(self, uec: dict, sent: dict, *,
                       consumer: bool = False) -> tuple[dict, bool, str | None, int | None]:
        """`sent` with the block's `exclusive`, cores, memory and scheduler directives as the template renders them for
        what this facility receives (the same render as `idle_release_s`'s: one, kept; `consumer`, a handoff's:
        rendered with no client runtime); whether a slice reaches the block — only where `exclusive` renders false;
        why it is the whole node where the template could not tell (`why_whole`); and the CPUs the block's worker gets
        where the render sets them (`handoff.usable_cpus`: parsl's cores_per_node). A value the template fixes is
        its own; one it renders as sent stays as sent (the terms say what raised it); its `scheduler_options` and
        `select_options` are the ones the block runs with (resources.options_size counts a whole node, GPUs, a node
        count and a walltime there). A `--mem` line of its own is the block's memory where it renders no
        mem_per_node (parsl writes its own `--mem` only for one, after the template's lines); a size line nothing here
        reads (a memory per CPU or GPU, a task count per node: "unsized") is the whole node it may be. No template
        read, a render that fails, or a value only the endpoint knows: no slice — the whole node is costed, never the
        slice ("account_first" where the account is the name the render needs and none is set yet)."""
        from .. import handoff, resources, template_render

        if not isinstance(self.template_text, str):
            return sent, False, None, None
        wire = self.dispatch_uec(dict(uec), block_memory=False)   # (`uec` carries it already where it applies)
        runtime = None if consumer else template_render.client_runtime()
        try:
            cfg = template_render.render(self.template_text, wire, runtime=runtime,
                                         endpoint_version=self.endpoint_version)
        except template_render.TemplateUnread as e:
            first = (self.account_required and not sent.get("account")
                     and e.missing == self.key_map.get("account", "account"))
            return sent, False, "account_first" if first else None, None
        cpus = handoff.usable_cpus(cfg, self.scheduler)
        out = dict(sent)
        for key in (resources.WHOLE, resources.CORES, resources.MEM, "scheduler_options", "select_options"):
            got = handoff.read(cfg, key, None)
            if got is handoff._UNSET:
                return sent, False, None, None
            if key == resources.WHOLE:
                out[key] = got if isinstance(got, bool) else None   # none rendered: parsl's whole node
            elif key in ("scheduler_options", "select_options"):
                if isinstance(got, str):
                    out[key] = got
            elif got is not None and got != wire.get(self.key_map.get(key, key)):
                out[key] = got
        own = handoff.read(cfg, "scheduler_options", None)
        lines = resources.options_size(own if isinstance(own, str) else None)
        if lines.unsized:
            return out, False, "unsized", cpus
        if lines.mem_gb and handoff.read(cfg, resources.MEM, None) is None:
            out[resources.MEM] = lines.mem_gb
        return out, out.get(resources.WHOLE) is False, None, cpus

    def renders(self, key: str) -> bool:
        """Whether the facility's published template (when it was read: `load_template`) looks up a block-size key,
        under the facility's name for it (`key_map`): `{{ exclusive }}`, `{% if mem_per_node is defined %}`
        (`template_render.renders`). A schema may list a key its template never uses; a template that cannot be read
        takes none."""
        from .. import template_render

        if not isinstance(self.template_text, str):
            return False
        try:
            return template_render.renders(self.template_text, self.key_map.get(key, key))
        except template_render.TemplateUnread:
            return False

    def _render_ahead(self) -> None:
        """What the notices read from the template, rendered (and kept) before they ask: its user endpoint's idle exit
        with no config — exactly the request `notices._uep_exit_s` makes (`handoff.uep_exit_of`)."""
        from .. import handoff, template_render

        handoff.uep_exit_of(self.template_text, {}, runtime=template_render.client_runtime(),
                            endpoint_version=self.endpoint_version)

    def idle_release_s(self, uec: dict) -> int | None:
        """The idle-release window of a block of the compute config `uec`: the registry's own value where it states
        one, else what the facility's template renders for what this facility receives (`dispatch_uec`), else None
        (unknown: nothing is presumed released)."""
        if self.max_idletime_s is not None:
            return int(self.max_idletime_s)
        return template_idle_s(self.template_text, self.dispatch_uec(dict(uec)), self.endpoint_version)

    def takes_size_key(self, key: str) -> bool:
        """Whether this facility's own template takes a block-size key (hpc-bridge's name: cores_per_node, mem_per_node,
        gpus_per_node, exclusive, nodes_per_block) — or the block's walltime (terms.walltime_refusal) — under the
        facility's name for it (`key_map`). A STRICT schema
        (additionalProperties: false, Anvil's) must list it — anything else is dropped at the wire — and where the
        published template was read, it must render it (`renders`: review round 2 — a schema listing is no evidence
        the template uses a key, nor is the registry entry sending it). With no template read, the schema listing it
        (Anvil's) or the registry entry sending it itself (`defaults.extra`) lets the request through, and the terms
        claim no slice on it (`block_size`). Never a key it would drop: a request it does not take is refused, not
        silently dropped (server._ensure_endpoint_up, terms.size_refusal)."""
        wire = self.key_map.get(key, key)
        sc = self.schema or {}
        raw = sc.get("properties")
        props: dict = raw if isinstance(raw, dict) else {}
        if sc.get("additionalProperties") is False and wire not in props:
            return False
        if isinstance(self.template_text, str):
            return self.renders(key)
        return wire in props or key in self._user_opts

    @classmethod
    def from_entry(cls, entry, *, account: str | None = None, client_factory=None) -> MEPFacility:
        """Build from a catalog entry that carries `compute_mep_uuid`.

        The entry's `compute`/`defaults` split maps straight onto the MEP's schema: pinned
        invariants (`interface`, `env_setup` → `worker_init`) + per-run tunables (`defaults.*`,
        including `init_blocks`, the warm-block knob). `account` is seeded only when given — the
        startup-pin path's HPC_BRIDGE_ACCOUNT (an env the server *demanded* must not be silently
        dropped); the agentic path supplies it per-user via ensure_endpoint_up(account=…). An empty
        one is removed by the constructor's filter. `compute: True` is added by shape_config('compute')."""
        c, d = entry.compute, entry.defaults
        opts = {
            "interface": c.interface,
            # "" ⇒ no worker_init of ours: the facility template's default runs (it installs the worker at
            # THIS client's SDK version — only right when that equals the facility's endpoint version)
            "worker_init": c.env_setup or None,
            "partition": d.partition,
            "walltime": d.walltime,
            "max_workers_per_node": d.max_workers_per_node,
            "nodes_per_block": d.nodes_per_block,
            "init_blocks": d.init_blocks,
            "max_blocks": d.max_blocks,
            "account": account,
            **(d.extra or {}),  # the facility template's own knobs (qos, cores_per_node, scheduler_options…)
        }
        fac = cls(
            endpoint_id=entry.compute_mep_uuid,
            name=c.endpoint_name or entry.id,
            user_opts=opts,
            scratch_root=c.scratch_root,
            account_required=entry.account_required,
            scheduler=c.scheduler,
            client_factory=client_factory,
        )
        fac.worker_version = getattr(c, "worker_version", "manager") or "manager"
        fac.key_map = dict(getattr(c, "key_map", None) or {})
        fac.partitions = tuple(getattr(d, "partitions", None) or ())
        fac.quick_partition = dict(getattr(d, "quick_partition", None) or {})
        fac.allocation_units = getattr(d, "allocation_units", None)
        fac.worker_env = getattr(c, "worker_env", None)
        fac.verification = getattr(entry, "verification", None)
        fac.node_exchange = getattr(c, "node_exchange", None)
        fac.node_proxy = getattr(c, "node_proxy", None)
        return fac

    def _pinned_gce_version(self) -> str | None:
        """The version the worker pool must run — the facility's USER endpoint's, per the entry's
        `worker_version`: the manager's (metadata), this client's SDK, or an explicit string."""
        if self.worker_version == "manager":
            # unreadable live version: the version the registry entry was proven with, rather than no pin at all
            return self.endpoint_version or getattr(self.worker_env, "verified_with", None)
        if self.worker_version == "client":
            try:
                from importlib.metadata import version

                return version("globus-compute-sdk")
            except Exception:  # noqa: BLE001 - SDK metadata unavailable: nothing to pin to
                return None
        return self.worker_version

    @staticmethod
    def _default_client():
        from globus_compute_sdk import Client

        from ..login import require_stored_login

        require_stored_login()   # no login stored: refused in words — the SDK's own login would read stdin
        return Client()

    async def provision(self, profile: Profile) -> EndpointHandle:
        # The facility already runs the manager; there is nothing to stand up and no SSH to make.
        # reused=True so ConnectFacilityResult reports a zero-SSH attach.
        return EndpointHandle(endpoint_id=self.endpoint_id, name=self.name, reused=True)

    async def manager_online(self, endpoint_id: str) -> bool:
        try:
            # The whole call — SDK Client construction (token-storage I/O) included — off the loop.
            status = await asyncio.to_thread(
                lambda: self._client_factory().get_endpoint_status(endpoint_id)
            )
        except LoginNeededError:
            raise   # no login stored (require_stored_login): not a status hiccup — the caller asks for a login
        except Exception:  # noqa: BLE001 - the canary is the real signal; a status hiccup must not read as offline
            # Best-effort: the MEP is administered infrastructure and the dispatch canary is the real
            # liveness check — a status-API error (or a foreign-endpoint read we can't see) must not
            # condemn a live endpoint to 'provisioning'. The template is still read: without it the worker
            # pin below would have no version to resolve to.
            await self.load_template()
            return True
        await self.load_template()  # the attach is the moment to learn the facility's contract
        return status.get("status", "online") == "online"

    async def load_template(self) -> None:
        """Read the facility's published template contract once (best-effort): the user_config_schema
        its manager validates against, its endpoint version, its display name."""
        if self.schema is not None or self.endpoint_version is not None:
            return
        # only THIS read's verdict counts: one that met no login sets it below; any other outcome — a read, or a
        # failure of another kind (a 503) once a login is stored — is not "no login" (review round 3: a stale flag
        # answered "no Globus login is stored" while authenticate() said one was)
        self.unread_for_login = False
        try:
            md = await endpoint_metadata(self._client_factory, self.endpoint_id)
        except LoginNeededError:
            # no Globus login stored (require_stored_login): not "not readable" — unread, and read once one is stored.
            # Until then no call is refused on what the template would say: a call that names a size asks for the
            # login instead (server._template_refusal), and the pass after it reads the template and checks the size
            self.unread_for_login = True
            return
        except Exception as exc:  # noqa: BLE001 - metadata is a courtesy; the canary still decides
            if login_expired(exc):  # not the facility: no block can start either until the user logs in again
                self._note(f"facility template not readable: {LOGIN_EXPIRED} — Globus refused to refresh it. The "
                           "user must log in to Globus again — call authenticate(force=True) and give the user its "
                           "link — before any block can start here")
                return
            self.template_notes.append(
                f"facility template not readable ({type(exc).__name__}): sending the entry's config as-is")
            return
        self.schema = md.get("user_config_schema") or None
        tmpl = md.get("user_config_template")
        self.template_text = tmpl if isinstance(tmpl, str) else None  # what it renders: a block-size key's evidence
        # first: what its endpoint passes a template (`_GC`, `_GC.env`, the bare `user_runtime`) hangs on its version,
        # which template_render.release reads
        self.endpoint_version = str(md.get("endpoint_version") or "") or None
        if self.template_text is not None:   # rendered now, off the loop: the notices read it kept
            await asyncio.to_thread(self._render_ahead)
        self.display_name = md.get("display_name") or None
        from ..catalog.entry import facility_fingerprint

        self.live_fingerprint = facility_fingerprint(md)
        if note := self.stale_worker_note():
            self._note(note)

    def stale_worker_note(self) -> str | None:
        """When the facility's live endpoint version differs from the one the registry entry was proven with:
        the facility upgraded since, so the packages its endpoint runs may have moved and the worker pool the
        entry installs may no longer match — a block that starts and bills while every result is dropped."""
        verified = getattr(self.worker_env, "verified_with", None)
        ver, live = self.verification, self.live_fingerprint or {}
        moved = []
        if verified and self.endpoint_version and not _same_version(self.endpoint_version, verified):
            moved.append(f"its endpoint now runs v{self.endpoint_version} (verified with v{verified})")
        vpy, lpy = getattr(ver, "python_version", None), live.get("python_version")
        # major.minor only here: every connecting agent sees this note, and an OS patch (3.13.13 → 3.13.14) must not
        # tell a whole room to stop — the registry health check still compares the full version
        if vpy and lpy and lpy.split(".")[:2] != vpy.split(".")[:2]:
            moved.append(f"it now runs Python {lpy} (verified with {vpy}) — a redeploy")
        vt, lt = getattr(ver, "template_sha256", None), live.get("template_sha256")
        if vt and lt and vt != lt:
            moved.append("its user template changed")
        if not moved:
            return None
        return ("STALE ENTRY: since the registry entry was verified, " + "; ".join(moved) + " — the worker it "
                "installs may no longer match the facility's endpoint. If a block starts but never answers, that is "
                "the likely cause: stop, tell the user, and report it to the hpc-bridge registry curator")

    def sanitize_uec(self, uec: dict) -> dict:
        """The final user_endpoint_config for a submit, made to fit the FACILITY's contract:
        - `{gce_version}` / `{python_version}` in worker_init resolved (the version skew fix); with no version to pin,
          the facility's default worker_init runs — except on a `match` entry, whose worker then refuses to start;
        - when the published schema forbids unknown keys, everything not in it is dropped (Anvil rejects
          `interface`, `compute`, `max_workers_per_node`; Delta ignores extras) and the drop is noted."""
        out = dict(uec)
        wi = out.get("worker_init")
        if isinstance(wi, str) and (GCE_VERSION_TOKEN in wi or PYTHON_VERSION_TOKEN in wi):
            gce = self._pinned_gce_version()
            if GCE_VERSION_TOKEN in wi and not gce and getattr(self.worker_env, "strategy", None) == "match":
                # never the facility's default here: it floats parsl, the skew `match` exists to prevent
                out["worker_init"] = _NO_GCE_REFUSAL
                self._note("worker version unknown: this facility's worker will not start (its default worker_init "
                           "would float parsl)")
            elif GCE_VERSION_TOKEN in wi and not gce:
                # no version to pin to: the facility's own default worker_init is the safer fallback
                out.pop("worker_init", None)
                self._note("worker version unknown: using the facility's default worker_init")
            else:
                py = f"{sys.version_info.major}.{sys.version_info.minor}"
                out["worker_init"] = (wi.replace(GCE_VERSION_TOKEN, gce or "")
                                      .replace(PYTHON_VERSION_TOKEN, py))
                live = self.worker_version != "manager" or self.endpoint_version
                source = (f"{self.worker_version} version" if live
                          else "the version this registry entry was verified with — the facility's live version "
                               "was not read")
                self._note(f"worker pool pinned to globus-compute-endpoint {gce} ({source}), "
                           f"python {py}")
        sc = self.schema or {}
        if sc.get("additionalProperties") is False:
            props = set((sc.get("properties") or {}).keys())
            allowed = props | INTERNAL_KEYS | {src for src, dst in self.key_map.items() if dst in props}
            dropped = sorted(k for k in out if k not in allowed)
            for k in dropped:
                out.pop(k)
            if dropped:
                self._note(f"keys not in the facility's template schema were dropped: {', '.join(dropped)}")
        return out

    def dispatch_uec(self, uec: dict, *, block_memory: bool = True) -> dict:
        """The config actually SENT with a submit: the runtime config minus the plugin's internal markers when
        the facility's schema forbids unknown keys. `compute: True` must stay in the runtime dict — the
        server's account/partition logic keys on it (dropping it there silently skipped the account the user
        confirmed; Anvil live, 2026-09-04) — but a strict schema would reject it on the wire. A memory above its cores'
        per-core share on a partition the registry knows raises the cores sent (resources.cores_for_memory: the count
        Slurm would raise the job to — the Anvil live test of 2026-11-10). A block's steward (stewards.KEY, carried in
        the runtime config and popped here, never sent as it is) becomes worker_init text after the rest is mapped:
        the snippet's facility form, then the config's own worker_init (stewards.into_facility_wire). A config without
        the key is sent exactly as before. The partition's block memory where it applies (`with_block_memory`;
        `block_memory` False: the render `block_size` reads, whose config already carries it)."""
        from .. import stewards

        steward = uec.get(stewards.KEY)
        if stewards.KEY in uec:
            uec = {k: v for k, v in uec.items() if k != stewards.KEY}
        if block_memory and callable(getattr(self, "with_block_memory", None)):   # (a duck-typed facility: none)
            uec = self.with_block_memory(uec)
        if stewards.MEM_KEY in uec:   # (the block memory pin: read above, never sent)
            uec = {k: v for k, v in uec.items() if k != stewards.MEM_KEY}
        wire = MEPFacility._wire(self, uec, cover=True)   # (called unbound by a duck-typed facility too)
        if steward is None:
            return wire
        return stewards.into_facility_wire(self, wire, steward, walltime=uec.get("walltime"))

    def _wire(self, uec: dict, *, cover: bool) -> dict:
        # facility-defined key names (NeSI: account -> ACCOUNT_ID, walltime -> WALL_TIME), applied here and only
        # here so a value the server wrote under hpc-bridge's name after construction is renamed too. A None
        # value is not sent under the facility's name (a required key must fail as "missing", not as null).
        uec = dict(uec)
        uec.pop("hpcb_block_memory", None)   # (stewards.MEM_KEY: a pin read before the wire, never sent)
        if uec.get("compute"):
            from .. import resources

            shape = resources.shape_of(self.partitions, uec.get("partition"))
            by_partition = shape is not None and shape.kind == "whole_node"
            if by_partition:
                # a partition the registry knows hands out whole nodes: the block IS one, so it says so where the
                # template takes it, and sends no slice's memory (review round 2: Anvil's `wholenode` was sent the
                # entry's cores_per_node: 1 and exclusive: false)
                uec.pop(resources.MEM, None)
                if self.takes_size_key(resources.WHOLE):
                    uec[resources.WHOLE] = True
                else:
                    uec.pop(resources.WHOLE, None)
            if by_partition or uec.get(resources.WHOLE) is True:
                # a whole node: its worker gets the node's cores. parsl's cores_per_node is the job's --cpus-per-task,
                # which SrunLauncher's step (the worker pool) is bound to, so a template's own default (Anvil's and
                # Delta's: 1) put every command and row on one CPU of a node billed whole (the Anvil field report of
                # 2026-12-09). At most a partition's MaxCPUsPerNode (more pends forever; the node still bills whole).
                # Never a slice's cores; none where the node's count is not known (the terms then say what the worker
                # gets: `block_size`'s usable_cpus).
                uec.pop(resources.CORES, None)
                if shape is not None and shape.cores and self.takes_size_key(resources.CORES):
                    uec[resources.CORES] = min(shape.cores, shape.max_cores_per_node or shape.cores)
            # the template's memory key takes whole GB (parsl's mem_per_node): rounded UP by the one rule the terms use
            # too (resources.whole_gb; resources.effective, channel "mep"; review G4 and its round 1)
            mem = uec.get(resources.MEM)
            if isinstance(mem, int | float) and not isinstance(mem, bool) and mem > 0:
                uec[resources.MEM] = resources.whole_gb(mem)
                cores = resources._int(uec.get(resources.CORES))
                if cover and cores and uec.get(resources.WHOLE) is not True:   # cores that cover the memory sent
                    uec[resources.CORES] = resources.cores_for_memory(cores, uec[resources.MEM], shape)
        for src, dst in self.key_map.items():
            if src in uec:
                val = uec.pop(src)
                if val is not None:
                    uec[dst] = val
        sc = self.schema or {}
        if sc.get("additionalProperties") is not False:
            return uec
        allowed = set((sc.get("properties") or {}).keys())
        return {k: v for k, v in uec.items() if k in allowed}

    def _note(self, msg: str) -> None:
        if msg not in self.template_notes:
            self.template_notes.append(msg)

    def config_template(self, profile: Profile) -> tuple[str, dict]:
        # Only user_endpoint_config defaults; the facility owns the real template (the '' slot is
        # unused). shape_config('compute') merges ``compute=True`` over these to form the UEC, then
        # `sanitize_uec` fits the result to the facility's published schema.
        return ("", dict(self._user_opts))
