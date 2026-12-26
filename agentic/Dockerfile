# Per-test runtime jail for the hpc-bridge agentic harness.
# The headless agent + hpc-bridge run here; SCOPED creds (test SSH key, test Globus
# identity, API key) are injected at RUN time (see cli/cell.py) — NEVER baked into the
# image, and the admin key is never present. Design: Planned/Agentic testing - Plan B.

# The Antigravity CLI (the `agy` operator), in a stage of its own: a change to the image below does not download it again,
# and `docker build --target agy` builds it alone. Its installer always takes the newest release, so this takes one
# release's tarball, checked by the SHA-512 in the manifest the installer reads (manifests/linux_<arch>.json). For a new
# release, copy the address and the sum of both manifests.
FROM python:3.11-slim AS agy
ARG AGY_RELEASE=1.6.4-4620199824064512
ENV AGY_CLI_DISABLE_AUTO_UPDATE=true
RUN case "$(dpkg --print-architecture)" in \
        arm64) file=linux-arm/cli_linux_arm64 sum=4ccca64dd7eb8aafcc0513350f4d7f3b46c71c2a71751eca329a0c492b4c59fe627d9e741786dcba0fb02c70143747392eb1380573ce0629690868afee409265 ;; \
        amd64) file=linux-x64/cli_linux_x64 sum=ec5844c3130cd78b9ccdb10ec9bf6f6ec960933b4cc3efe7c23c6a80b4635591d2a4b3cc9d8e25c5afe0b60adddca3452cbea67112bade42f09240ad5e1d3272 ;; \
        *) echo "no Antigravity CLI for $(dpkg --print-architecture)" >&2; exit 1 ;; \
    esac \
    && cd /tmp && python -c "import sys, urllib.request; urllib.request.urlretrieve(sys.argv[1], 'agy.tar.gz')" \
        "https://storage.googleapis.com/antigravity-public/antigravity-cli/${AGY_RELEASE}/${file}.tar.gz" \
    && echo "${sum}  agy.tar.gz" | sha512sum -c - && tar -xzf agy.tar.gz antigravity \
    && install -m 755 antigravity /usr/local/bin/agy && rm agy.tar.gz antigravity && agy --version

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
# another (cli/cell.py: HPCB_CLAUDE_AGENT_SDK): 0.2.152 bundles Claude Code 2.1.259, which refuses claude-opus-5-5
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
# Codex and Pi at their latest releases — the `codex` / `pi` operators (agentic/harness/operators/cli_runner.py) drive them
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
# The Antigravity CLI from its stage above. The CLI replaces itself in the background unless it is told not to.
COPY --from=agy /usr/local/bin/agy /usr/local/bin/agy
ENV AGY_CLI_DISABLE_AUTO_UPDATE=true

# OLDER hpc-bridge releases, beside the code under test: the returning-user cells' first session runs one
# (agentic/harness/world/prev_release.py). cli/cell.py and cli/suite.py export each SLOT — `previous` (the release before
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
# repo root (cli/cell.py builds from there); .dockerignore trims it.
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
# The harness is a package of the checkout (`python -m agentic.harness.run`).
ENV HOME=/home/agent \
    PYTHONPATH=/work/hpc-bridge
ENTRYPOINT ["/work/hpc-bridge/agentic/entrypoint.sh"]
