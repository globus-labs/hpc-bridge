# Per-test runtime jail for the hpc-bridge agentic harness.
# The headless agent + hpc-bridge run here; SCOPED creds (test SSH key, test Globus
# identity, API key) are injected at RUN time (see run_smoke.sh) — NEVER baked into the
# image, and the admin key is never present. Design: Planned/Agentic testing - Plan B.
FROM python:3.11-slim

# System deps: ssh client (hpc-bridge's control plane), git/curl/ca-certs. No Node: the Python Agent
# SDK BUNDLES the Claude Code CLI it spawns (the npm CLI on Node 20 — EOL 2026-04 — was dead weight;
# dependency audit 2026-09-03).
RUN apt-get update && apt-get install -y --no-install-recommends \
        openssh-client git curl ca-certificates \
        build-essential python3-dev libatomic1 xz-utils \
    && rm -rf /var/lib/apt/lists/*

# uv (hpc-bridge launches its MCP server via `uv run`) — pinned: a floating `latest` made builds drift by the day
COPY --from=ghcr.io/astral-sh/uv:0.12.9 /uv /usr/local/bin/uv

# The Python Agent SDK (bundles the Claude Code CLI it drives) — pinned; it releases near-daily. A side image may build
# another (run_smoke.sh: HPCB_CLAUDE_AGENT_SDK): 0.2.152 bundles Claude Code 2.1.259, which refuses claude-opus-5-5
# ("version 2.1.280 or newer is required"); 0.2.190 bundles 2.1.337 (the value study's pilot, 2026-12-16).
ARG CLAUDE_AGENT_SDK_VERSION=0.2.152
RUN pip install --no-cache-dir "claude-agent-sdk==${CLAUDE_AGENT_SDK_VERSION}"

# NousResearch hermes-agent — a SECOND operator harness, so the same scenarios can be driven by a non-Claude model
# (via ALCF inference) as well as by Claude Code. Only used when HPCB_OPERATOR=hermes; a no-op for the default Claude path.
# PINNED to the exact upstream commit the maintainer runs locally (v0.21.0). NOT the PyPI build: PyPI's latest is 0.19.0,
# whose MCP client reads the removed camelCase `CallToolResult.isError` and crashes on EVERY tool result with
# "AttributeError: 'CallToolResult' object has no attribute 'isError'" — surfacing to the model as "server unreachable".
# hermes blocks non-editable wheel builds by design, so clone + editable-install (its MCP types are vendored; core deps only).
RUN git clone -q https://github.com/NousResearch/hermes-agent.git /opt/hermes-agent \
    && git -C /opt/hermes-agent checkout -q 245e48008fa814b3251f50755eb656bd9fb86cb1 \
    && pip install --no-cache-dir -e /opt/hermes-agent
# ACP (Agent Client Protocol): needed for `hermes acp` AND for our agent-agnostic ACP benchmark client
# (agentic/harness/acp_client.py). PINNED to what hermes 0.21.0 declares: under 0.12.1 `hermes acp` refuses to start
# ("ACP dependencies not installed" — its own dependency check; live 2026-09-08), while the Claude adapter works with
# either. 0.12.x adds the ELICITATION client methods the adapter's unreleased structured asks will need — when that
# lands, hermes needs its own venv (or a newer hermes) before this pin can move. acp_client adapts the permission
# outcome shape per release.
RUN pip install --no-cache-dir agent-client-protocol==0.9.0
# Node + Zed's claude-agent-acp: Claude Code as an ACP agent — the SECOND harness on the benchmark's harness axis
# (agentic/harness/acp_runner.py drives it with the same client/human-sim/graders as hermes). Node 22 via NodeSource
# (Debian's nodejs is too old); the adapter is pinned (its published 0.23.1 disallows AskUserQuestion → prose asks).
RUN curl -fsSL https://deb.nodesource.com/setup_22.x | bash - \
    && apt-get install -y --no-install-recommends nodejs && rm -rf /var/lib/apt/lists/* \
    && npm install -g --no-audit --no-fund @zed-industries/claude-agent-acp@0.23.1 \
    && claude-agent-acp --version >/dev/null 2>&1 || true
# Codex and Pi at their latest releases — the `codex` / `pi` operators (agentic/harness/cli_runner.py) drive them
# headless on the ALCF model, configured as docs/user/other-hosts.md tells a user to.
ARG CODEX_VERSION=0.162.0
ARG PI_VERSION=1.1.0
RUN npm install -g --no-audit --no-fund "@openai/codex@${CODEX_VERSION}" "@earendil-works/pi-coding-agent@${PI_VERSION}"
# The non-root user exists BEFORE the code layers so the latest Hermes (the `hermes21` operator) installs as that user,
# with its official installer (it brings its own Python 3.14 + Node; libatomic1 above is for that Node), in a layer
# that code edits do not invalidate. The older pinned hermes (`hermes` operator) stays the pip install above.
RUN useradd --create-home --uid 1000 agent
ARG HERMES_REF=v0.21.6
USER agent
RUN curl -fsSL https://hermes-agent.nousresearch.com/install.sh \
        | bash -s -- --skip-setup --skip-browser --skip-computer-use --branch "${HERMES_REF}" \
    && /home/agent/.local/bin/hermes --version
USER root

# OLDER hpc-bridge releases, beside the code under test: the returning-user cells' first session runs one
# (agentic/harness/prev_release.py). run_smoke.sh and run_suite.py export each SLOT — `previous` (the release before
# this version, from pyproject's version history) and every pinned version (0.1.20: the Perlmutter replay) — into
# agentic/.prev-release/<slot> (its tree in src/; VERSION, COMMIT, DATE) before every build; each is installed from its
# OWN lock into /opt/hpcb-prev/<slot>/venv, so its server is /opt/hpcb-prev/<slot>/venv/bin/hpc-bridge. A slot not
# exported has no venv, and a cell that needs it is refused. Above the code layers: it changes once per release.
COPY agentic/.prev-release /opt/hpcb-prev
RUN for d in /opt/hpcb-prev/*/; do \
        d="${d%/}"; [ -f "$d/VERSION" ] || continue; \
        ( cd "$d/src" && UV_PROJECT_ENVIRONMENT="$d/venv" uv sync -q --frozen --no-editable --extra integration ) \
            && "$d/venv/bin/python" -c "import hpc_bridge.server" || exit 1; \
    done; chown -R 1000:1000 /opt/hpcb-prev

# The hpc-bridge repo (plugin + MCP server + skill + harness). Build context is the
# repo root (run_smoke.sh builds from there); .dockerignore trims it.
WORKDIR /work/hpc-bridge
# Deps layer — copy ONLY what `uv sync` needs (pyproject + lock + the package src, per
# hatchling packages=["src/hpc_bridge"]), so editing harness/scenario code below doesn't
# bust this cache and recompile psutil every iteration.
COPY pyproject.toml uv.lock ./
COPY src ./src
# The wheel force-includes the two guidance files of skills/driving-hpc, so they must be present when `uv sync`
# builds hpc-bridge: they are copied in the deps layer (they change rarely, so they barely affect caching).
COPY skills/driving-hpc/SKILL.md skills/driving-hpc/reach.md ./skills/driving-hpc/
RUN uv sync --extra integration
# The rest of the repo (harness, scenarios, skill, .mcp.json, entrypoint).
COPY . /work/hpc-bridge
# What this image is built from (`git describe --always --dirty`), so a run's bundle pins the CODE it exercised —
# the launch-time HEAD on the host can move under a long suite (one 2026-09-03 image was recorded under two SHAs).
ARG GIT_DESCRIBE=unknown
RUN echo "$GIT_DESCRIBE" > /work/hpc-bridge/BUILD_INFO

# Non-root user — Claude Code refuses --dangerously-skip-permissions (bypassPermissions)
# under root/sudo. Own the repo + venv so `uv run` can use it as this user.
RUN chmod +x /work/hpc-bridge/agentic/entrypoint.sh \
    && chown -R agent:agent /work/hpc-bridge
USER agent
# Harness modules are flat (invariants / trace_adapter / runner import each other).
ENV HOME=/home/agent \
    PYTHONPATH=/work/hpc-bridge/agentic/harness
ENTRYPOINT ["/work/hpc-bridge/agentic/entrypoint.sh"]
