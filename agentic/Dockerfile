# Per-test runtime jail for the hpc-bridge agentic harness.
# The headless agent + hpc-bridge run here; SCOPED creds (test SSH key, test Globus
# identity, API key) are injected at RUN time (see run_smoke.sh) — NEVER baked into the
# image, and the admin key is never present. Design: Planned/Agentic testing - Plan B.
FROM python:3.11-slim

# System deps: ssh client (hpc-bridge's control plane), git/curl/ca-certs. The Claude Code CLI needs no Node here: the
# Python Agent SDK BUNDLES the one it spawns (Node is installed below, for Codex and Pi).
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

# What the harness itself imports under this system Python (entrypoint.sh runs run.py with it, not with the project's
# venv): `mcp` (script_runner's MCP client; the range is pyproject's) and PyYAML (cli_runner, live/ and the seeds). Named
# here so no other package has to bring them.
RUN pip install --no-cache-dir "mcp>=1.28.1,<2" "pyyaml>=6"

# Node 22 via NodeSource (Debian's nodejs is too old): Codex and Pi are npm packages.
RUN curl -fsSL https://deb.nodesource.com/setup_22.x | bash - \
    && apt-get install -y --no-install-recommends nodejs && rm -rf /var/lib/apt/lists/* \
    && node --version
# Codex and Pi at their latest releases — the `codex` / `pi` operators (agentic/harness/cli_runner.py) drive them
# headless on the ALCF model, configured as docs/user/other-hosts.md tells a user to.
ARG CODEX_VERSION=0.162.0
ARG PI_VERSION=1.1.0
RUN npm install -g --no-audit --no-fund "@openai/codex@${CODEX_VERSION}" "@earendil-works/pi-coding-agent@${PI_VERSION}"
# The non-root user exists BEFORE the code layers so the latest Hermes (the `hermes21` operator) installs as that user,
# with its official installer (it brings its own Python 3.14 + Node; libatomic1 above is for that Node), in a layer
# that code edits do not invalidate.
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
