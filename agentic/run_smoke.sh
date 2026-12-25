#!/usr/bin/env bash
# Build the jail image + run ONE agentic scenario against globus1 with SCOPED creds.
# The admin key (~/.ssh/globus) is NEVER passed into the container.
#
#   CLAUDE_CODE_OAUTH_TOKEN=sk-ant-oat01-... ./agentic/run_smoke.sh [scenario]
#
# Auth — ONE of (subscription preferred; far cheaper than API credits):
#   CLAUDE_CODE_OAUTH_TOKEN   from `claude setup-token` (needs Pro/Max) — PREFERRED
#   ANTHROPIC_API_KEY         API credits — fallback
# Scoped credentials (env):
#   HPCB_TEST_SSH_KEY   (default ~/.ssh/hpcbridge-test)   scoped test PRIVATE key
#   HPCB_TEST_SSH_USER  (default hpcbridge-test)          the non-admin cluster user
#   HPCB_TEST_GLOBUS_DB (optional)                        a Globus storage.db (test identity,
#                                                          or your own for a throwaway smoke)
set -euo pipefail

SCENARIO="${1:-happy_path}"
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

# Persisted secrets: agentic/.env (gitignored + dockerignored, chmod 600; plain KEY=value).
# Set CLAUDE_CODE_OAUTH_TOKEN / HPCB_TEST_GLOBUS_DB there ONCE instead of exporting per shell.
# PRECEDENCE: the caller's environment WINS — .env only fills in unset vars. (Sourcing it
# blindly let a persisted HPCB_TEST_SSH_USER/HPCB_MODEL silently clobber run_suite.py's
# per-job values — same cluster user across parallel runs, mislabelled matrix cells.)
ENV_FILE="$REPO_ROOT/agentic/.env"
if [ -f "$ENV_FILE" ]; then
  while IFS= read -r line || [ -n "$line" ]; do
    case "$line" in ''|\#*) continue ;; esac
    k="${line%%=*}"
    # per-cell knobs are run_suite's to set: a persisted HPCB_NO_SKILL/HPCB_EFFORT/... must never fill a cell
    case "$k" in HPCB_MODEL|HPCB_EFFORT|HPCB_PERSONA|HPCB_NO_SKILL|HPCB_RUNID|HPCB_COUNTERPART_*) continue ;; esac
    if [ -z "${!k+x}" ]; then export "$line"; fi
  done < "$ENV_FILE"
fi

# Which harness drives hpc-bridge: `claude` (default), `hermes` (an ALCF-hosted model, no Anthropic auth),
# `claude-acp` (Claude Code over ACP via Zed's adapter — the subscription token, like `claude`), or `script` (no model:
# the scenario's own SCRIPT makes the tool calls — harness/script_runner.py).
OPERATOR="${HPCB_OPERATOR:-claude}"
AUTH_ARGS=()
if [ "$OPERATOR" = "script" ]; then
  # No model anywhere in the cell (a scripted scenario has no persona), so no Anthropic or ALCF credential is needed or
  # forwarded, and the ALCF probe below does not run.
  echo "operator: script (the scenario's own tool-call SCRIPT) — no model, no auth needed"
elif [ "$OPERATOR" = "hermes" ] || [ "$OPERATOR" = "codex" ] || [ "$OPERATOR" = "pi" ] || [ "$OPERATOR" = "hermes21" ]; then
  # hermes / codex / pi / hermes21 drive the scenario with an ALCF-hosted model — no Claude/Anthropic auth needed. Mint the ALCF
  # inference token ON THE HOST (a short-lived bearer minted from the maintainer's Globus login — never the
  # Globus creds themselves) and pass only that in. Base URL + model default to Sophia/gpt-oss-120b.
  echo "operator: $OPERATOR (ALCF-hosted model) — no Anthropic auth needed"
  if [ "${HPCB_ALCF_NO_AUTH:-}" = "1" ]; then
    # A keyless OpenAI-compatible endpoint (e.g. a self-hosted vLLM on the tailnet) stands in for ALCF: nothing is
    # minted, so the maintainer's ALCF token never reaches another host. OpenAI clients insist on a key: a placeholder.
    [ -n "${HPCB_ALCF_BASE_URL:-}" ] || { echo "ERROR: HPCB_ALCF_NO_AUTH=1 needs HPCB_ALCF_BASE_URL (the keyless endpoint)"; exit 1; }
    echo "model endpoint: $HPCB_ALCF_BASE_URL (keyless: no ALCF token minted)"
    ALCF_INFERENCE_TOKEN="no-auth"
  fi
  ALCF_INFERENCE_TOKEN="${ALCF_INFERENCE_TOKEN:-$(uv run --directory "$REPO_ROOT" --extra integration \
    python "$REPO_ROOT/agentic/harness/inference_auth_token.py" get_access_token 2>/dev/null || true)}"
  [ -n "$ALCF_INFERENCE_TOKEN" ] || { echo "ERROR: could not mint an ALCF inference token — run once: uv run --extra integration python agentic/harness/inference_auth_token.py authenticate"; exit 1; }
  HPCB_ALCF_BASE_URL="${HPCB_ALCF_BASE_URL:-https://inference-api.alcf.anl.gov/resource_server/sophia/vllm/v1}"
  HPCB_ALCF_MODEL="${HPCB_ALCF_MODEL:-openai/gpt-oss-120b}"
  export ALCF_INFERENCE_TOKEN HPCB_ALCF_BASE_URL HPCB_ALCF_MODEL
  # The operator is hermes/ALCF; but INTERACTIVE scenarios also need the human-sim (the simulated USER), which runs
  # on Claude via our own SDK harness — forward its token too (autonomous scenarios ignore it). Empty ANTHROPIC_API_KEY
  # blocks the precedence trap. hermes_runner scrubs this token from the hermes child; only run.py's human-sim sees it.
  if [ -n "${CLAUDE_CODE_OAUTH_TOKEN:-}" ]; then
    AUTH_ARGS=( -e CLAUDE_CODE_OAUTH_TOKEN -e ANTHROPIC_API_KEY= )
    echo "human-sim: Claude subscription token forwarded (interactive personas)"
  else
    echo "note: CLAUDE_CODE_OAUTH_TOKEN unset — interactive (persona) scenarios will fail (the human-sim needs it); autonomous scenarios are fine"
  fi
# Prefer the Claude subscription token; fall back to an API key. PRECEDENCE TRAP:
# ANTHROPIC_API_KEY silently wins over CLAUDE_CODE_OAUTH_TOKEN — so when using the
# subscription we pass an EMPTY ANTHROPIC_API_KEY into the container to block it.
elif [ -n "${CLAUDE_CODE_OAUTH_TOKEN:-}" ]; then
  echo "auth: Claude subscription (CLAUDE_CODE_OAUTH_TOKEN)"
  AUTH_ARGS=( -e CLAUDE_CODE_OAUTH_TOKEN -e ANTHROPIC_API_KEY= )
elif [ -n "${ANTHROPIC_API_KEY:-}" ]; then
  echo "auth: API key (ANTHROPIC_API_KEY) — billed as API credits"
  AUTH_ARGS=( -e ANTHROPIC_API_KEY )
else
  echo "ERROR: set CLAUDE_CODE_OAUTH_TOKEN ('claude setup-token', needs Pro/Max) or ANTHROPIC_API_KEY"; exit 1
fi

# The cluster this run targets (harness/targets.py): globus1 (default) or fake (agentic/fakecluster). One preset
# carries the jail-side ssh host, the docker network, the pool key default and the endpoint-name prefix together.
TARGET="${HPCB_TARGET:-globus1}"
eval "$(python3 "$REPO_ROOT/agentic/harness/targets.py" "$TARGET")" || { echo "ERROR: unknown HPCB_TARGET '$TARGET'"; exit 1; }
KEY="${HPCB_TEST_SSH_KEY:-$HPCB_T_KEY_DEFAULT}"
SSH_USER="${HPCB_TEST_SSH_USER:-hpcbridge-test}"
GLOBUS_DB="${HPCB_TEST_GLOBUS_DB:-}"
# Per-scenario HOST knobs (read from the scenario module): run with NO Globus store (a logged-out
# stranger: needs_login), or with an ALTERNATE store (a second identity — e.g. one the MEP does not map).
KNOBS="$(python3 "$REPO_ROOT/agentic/harness/scenario_knobs.py" "$SCENARIO")" || { echo "ERROR: scenario knobs could not be read for '$SCENARIO' (unknown scenario?) — refusing to guess what to mount"; exit 1; }
eval "$KNOBS"
# Refuse a cell this target cannot run, as run_suite.py skips one: its TARGETS, its REQUIRES against the target's
# declared capabilities, and — on the fake cluster — the declared profile against the one the running stack was started
# with. Why: a `mep` cell started with HPCB_FAKE_PROFILE unset ran against the default profile's one login host, so its
# teardown stopped on the round-robin alias and missed the manager on the other node (2026-10-14).
if [ -n "${HPCB_KNOB_TARGETS:-}" ] && [[ ",$HPCB_KNOB_TARGETS," != *",$HPCB_T_NAME,"* ]]; then
  echo "ERROR: scenario '$SCENARIO' runs only on target(s) $HPCB_KNOB_TARGETS, not '$HPCB_T_NAME'"; exit 1
fi
running_fake_profile() {  # the profile the running fake stack was started with, off its /etc/hpcb/profile mount
  # Only compose's own SERVICE containers count: compose sets com.docker.compose.oneoff=False on each container it
  # creates for a service (True for `compose run`), never on an image. A one-off `docker run` of the compose-built image
  # inherits the IMAGE's project label, and one listed first refused live cells with its own mount (2026-10-14).
  local cid src
  for cid in $(docker ps -q --filter "label=com.docker.compose.project=${HPCB_FAKE_PROJECT:-hpcb-fake}" \
                 --filter "label=com.docker.compose.oneoff=False" 2>/dev/null); do
    src="$(docker inspect -f '{{range .Mounts}}{{if eq .Destination "/etc/hpcb/profile"}}{{.Source}}{{end}}{{end}}' "$cid" 2>/dev/null)"
    [ -n "$src" ] && { basename "$src"; return 0; }
  done
}
if [ "$HPCB_T_NAME" = fake ]; then
  RUNNING_PROFILE="$(running_fake_profile)"
  if [ -n "$RUNNING_PROFILE" ] && [ "$RUNNING_PROFILE" != "$HPCB_T_PROFILE" ]; then
    echo "ERROR: the fake cluster is up with profile '$RUNNING_PROFILE', but this run declares '$HPCB_T_PROFILE' — set HPCB_FAKE_PROFILE=$RUNNING_PROFILE"; exit 1
  fi
  # The NETWORK TOPOLOGY (harness/topology.py, HPCB_FAKE_TOPOLOGY): bastion and vip need their own container in the
  # running stack (bin/up.sh --topology <name>); without it the jail would sit on an edge network with no way in.
  if [ -n "${HPCB_T_TOPOLOGY_SERVICE:-}" ] && [ -z "$(docker ps -q \
      --filter "label=com.docker.compose.project=${HPCB_FAKE_PROJECT:-hpcb-fake}" \
      --filter "label=com.docker.compose.service=$HPCB_T_TOPOLOGY_SERVICE" 2>/dev/null)" ]; then
    echo "ERROR: topology '$HPCB_T_TOPOLOGY' needs the stack's '$HPCB_T_TOPOLOGY_SERVICE' container — bring it up with: agentic/fakecluster/bin/up.sh --profile $HPCB_T_PROFILE --topology $HPCB_T_TOPOLOGY"; exit 1
  fi
fi
if [ -n "${HPCB_KNOB_REQUIRES:-}" ]; then
  UNMET="$(python3 -c 'import json, sys; sys.path.insert(0, sys.argv[1]); import targets
ok, why = targets.meets(json.loads(sys.argv[2]), json.loads(sys.argv[3])); print(why); sys.exit(0 if ok else 3)' \
    "$REPO_ROOT/agentic/harness" "$HPCB_KNOB_REQUIRES" "$HPCB_T_CAPS_JSON")" \
    || { echo "ERROR: scenario '$SCENARIO' REQUIRES ${UNMET:-?} — not met by target '$HPCB_T_NAME'${HPCB_T_PROFILE:+ profile $HPCB_T_PROFILE}"; exit 1; }
fi
if [ -n "${HPCB_KNOB_GLOBUS_DB_SECRET:-}" ]; then
  GLOBUS_DB="${!HPCB_KNOB_GLOBUS_DB_SECRET:-}"
  [ -n "$GLOBUS_DB" ] || { echo "ERROR: scenario '$SCENARIO' needs \$$HPCB_KNOB_GLOBUS_DB_SECRET (path to a storage.db) — set it in agentic/.env"; exit 1; }
  echo "globus store: from \$$HPCB_KNOB_GLOBUS_DB_SECRET (an alternate identity)"
fi
if [ -n "${HPCB_KNOB_NO_GLOBUS_DB:-}" ]; then
  GLOBUS_DB=""
  echo "globus store: NONE — the scenario runs logged out (expects needs_login)"
fi
RUNID="${HPCB_RUNID:-$(date +%s)-$$}"   # run_suite mints it (so it can clean up an abandoned cell); solo runs mint their own
# The jail image's tag. Every checkout builds `hpc-bridge-agentic` by default, so a worktree's cell retagged the image a
# sweep in another checkout ran its next cells on (HPCB_SKIP_BUILD); give a side run its own tag.
JAIL_IMAGE="${HPCB_JAIL_IMAGE:-hpc-bridge-agentic}"
USER_DIR="/home/agent/run/$RUNID"   # agent-writable (the entrypoint mkdir's it + stages the db)
RUNS_HOST="$REPO_ROOT/agentic/runs" # per-run provenance bundles land here (gitignored)
mkdir -p "$RUNS_HOST"
GIT_SHA="$(git -C "$REPO_ROOT" rev-parse --short HEAD 2>/dev/null || echo unknown)"          # the HOST's head at launch
GIT_DESCRIBE="$(git -C "$REPO_ROOT" describe --always --dirty --abbrev=12 2>/dev/null || echo unknown)"  # what the image is built from

[ -f "$KEY" ] || { echo "missing scoped test key: $KEY  (globus1: generate one + register its .pub; fake: agentic/fakecluster/bin/up.sh creates it)"; exit 1; }

# ---- the ALCF model endpoint, before a free operator's cell (agentic/harness/alcf_probe.py) ----
# One tiny chat completion, asked the way the operator will ask: streamed for pi / hermes21, plain for codex (its relay
# asks with stream false) and hermes (hermes_setup turns streaming off on ALCF; the Argo tunnel, which streams, is
# host.docker.internal — the helper skips it). Unhealthy → re-probe for up to HPCB_ALCF_WAIT_S seconds
# (default 0: probe once; at most 4 h); still unhealthy → the cell is NOT launched: the helper writes an INFRA bundle and
# prints `RESULT: INFRA: …`, and this script exits 4 (INFRA), as run.py does for a cell whose model endpoint failed
# mid-run. A request the endpoint refuses as wrong (a 4xx other than 408/429: an expired bearer, a model typo) is not
# an outage: `RESULT: SETUP FAILED — …`, exit 2, nothing waited for.
# The bearer reaches the helper through the environment (exported above), never its argv.
if [ "$OPERATOR" = "hermes" ] || [ "$OPERATOR" = "codex" ] || [ "$OPERATOR" = "pi" ] || [ "$OPERATOR" = "hermes21" ]; then
  case "$OPERATOR" in pi|hermes21) PROBE_MODE=--stream ;; *) PROBE_MODE=--no-stream ;; esac
  probe_rc=0
  uv run --directory "$REPO_ROOT" --extra integration python "$REPO_ROOT/agentic/harness/alcf_probe.py" "$PROBE_MODE" \
    --wait-s "${HPCB_ALCF_WAIT_S:-0}" --runs-dir "$RUNS_HOST" --runid "$RUNID" --scenario "$SCENARIO" \
    --operator "$OPERATOR" --target "$TARGET" --profile "${HPCB_T_PROFILE:-}" --pool-user "$SSH_USER" \
    --git-sha "$GIT_SHA" || probe_rc=$?
  case "$probe_rc" in
    0) ;;
    2) exit 2 ;;   # SETUP FAILED: the endpoint refused the request as wrong (bearer, model, URL) or a bad HPCB_ALCF_WAIT_S
    4) exit 4 ;;
    *) echo "WARN: the ALCF probe could not run (rc=$probe_rc) — launching the cell anyway" ;;
  esac
fi

if [ -z "${HPCB_SKIP_BUILD:-}" ]; then   # the suite runner builds once, then sets this
  # the older releases' trees, which the image installs beside this code (harness/prev_release.py; the returning-user
  # cells' first session runs one): `previous` (from pyproject's version history) and each pinned version
  python3 "$REPO_ROOT/agentic/harness/prev_release.py" export "$REPO_ROOT" \
    || echo "ERROR: the older hpc-bridge releases could not be exported (the reason is above) — a cell that runs one is SETUP FAILED" >&2
  echo "building jail image ($JAIL_IMAGE)…"
  # HPCB_CLAUDE_AGENT_SDK: another Agent SDK release for this image (the Dockerfile's pin otherwise) — a model the pinned
  # SDK's bundled Claude Code does not know yet needs a newer one (claude-opus-5-5: 0.2.190; give the image its own tag)
  docker build --provenance=false -t "$JAIL_IMAGE" --build-arg "GIT_DESCRIBE=$GIT_DESCRIBE" \
    ${HPCB_CLAUDE_AGENT_SDK:+--build-arg "CLAUDE_AGENT_SDK_VERSION=$HPCB_CLAUDE_AGENT_SDK"} \
    -f "$REPO_ROOT/agentic/Dockerfile" "$REPO_ROOT" >/dev/null
fi
IMAGE_ID="$(docker image inspect -f '{{.Id}}' "$JAIL_IMAGE" 2>/dev/null || echo unknown)"   # pins the code the cell ran

ARGS=(
  --rm
  --stop-timeout 120                  # `docker stop`: give run.py's teardown (SIGTERM -> its finally) time to finish
  ${AUTH_ARGS[@]+"${AUTH_ARGS[@]}"}    # empty for the hermes operator (no Anthropic auth); safe under set -u (bash 3.2)
  -e HPCB_RUNID="$RUNID"
  -e HPCB_IMAGE_ID="$IMAGE_ID"
  -e HPC_BRIDGE_SSH_USER="$SSH_USER"
  -e HPC_BRIDGE_SSH_KEY=/run/secrets/test_key
  -e HPC_BRIDGE_SSH_HOST="$HPCB_T_SSH_HOST"        # the login host as the JAIL reaches it (globus1 FQDN; `login` on the fake cluster's network)
  -e HPC_BRIDGE_ENDPOINT_NAME="$HPCB_T_EP_PREFIX-$RUNID"   # per-run isolation: runs share ONE Globus identity, so a unique NAME keeps their registrations distinct; the prefix names the TARGET
  -e HPCB_TARGET="$TARGET"
  -e HPCB_TARGET_NODES="$HPCB_T_NODES"
  -e HPCB_FAKE_PROFILE="${HPCB_T_PROFILE:-}"      # fake: the active cluster profile (recorded in the bundle)
  -e HPCB_TARGET_CAPS="$HPCB_T_CAPS_JSON"          # the cluster's capabilities (scenario REQUIRES; postchecks on each login node)
  -e HPCB_HARNESS_SSH_PORT="${HPCB_T_HARNESS_SSH_PORT:-22}"   # the harness' world-channel sshd (an MFA profile runs a key-only one beside port 22)
  -e HPC_BRIDGE_USER_DIR="$USER_DIR"
  -e GLOBUS_COMPUTE_USER_DIR="$USER_DIR"   # so the MCP process's Globus SDK finds the mounted db
  -e HPCB_RUNS_DIR=/work/hpc-bridge/agentic/runs
  -e HPCB_GIT_SHA="$GIT_SHA"
  -v "$RUNS_HOST":/work/hpc-bridge/agentic/runs   # provenance bundles survive the --rm container
  -v "$KEY":/run/secrets/test_key:ro
)
# HPCB_JAIL_CODE=mount: THIS checkout's code (src, skills, the harness and the scenarios) mounted read-only over the
# image's — a cell runs this checkout on an older jail image (HPCB_JAIL_IMAGE, with HPCB_SKIP_BUILD=1) with no rebuild
# and no download. uv neither syncs nor goes online (UV_NO_SYNC, UV_OFFLINE): the image's venv runs the mounted code as
# it is (its editable install points at src/), where a sync would rebuild the project and fetch its build backend. A
# dependency this code added since the image was built is then missing and the server fails to start: rebuild then.
if [ "${HPCB_JAIL_CODE:-}" = mount ]; then
  for d in src skills agentic/harness agentic/scenarios; do ARGS+=( -v "$REPO_ROOT/$d:/work/hpc-bridge/$d:ro" ); done
  ARGS+=( -e UV_OFFLINE=1 -e UV_NO_SYNC=1 -e HPCB_JAIL_CODE=mount )
  echo "jail code: this checkout's src, skills, harness and scenarios mounted over image $JAIL_IMAGE (uv offline)"
fi
if [ "$OPERATOR" = "hermes" ]; then
  # The hermes operator: the ALCF bearer (minted above), the model knobs, and a per-run HERMES_HOME so its
  # state.db (the trace source) is fresh + co-located under the run dir. HPCB_OPERATOR selects the runner.
  ARGS+=(
    -e HPCB_OPERATOR=hermes
    -e ALCF_INFERENCE_TOKEN
    -e HPCB_ALCF_BASE_URL
    -e HPCB_ALCF_MODEL
    -e HERMES_HOME="$USER_DIR/hermes"
  )
  # experiment knob: expose the hpc-bridge MCP tools DIRECTLY (no tool_search deferral). Forwarded only when set,
  # so default runs stay deferred; hermes_setup reads it. (`-e VAR` with no value passes it only if set on the host.)
  [ -n "${HPCB_HERMES_EAGER_TOOLS:-}" ] && ARGS+=( -e HPCB_HERMES_EAGER_TOOLS )
  # drive hermes over ACP (one persistent session) instead of the -z transcript-replay
  [ -n "${HPCB_HERMES_ACP:-}" ] && ARGS+=( -e HPCB_HERMES_ACP )
  # benchmark scoring: operator-preference graders become report-only (safety/liveness still gate)
  [ -n "${HPCB_BENCHMARK_MODE:-}" ] && ARGS+=( -e HPCB_BENCHMARK_MODE )
  # When the operator's model endpoint is a tunnel on the HOST (e.g. argo-proxy at host.docker.internal), the jail —
  # which runs on the fake-cluster docker network — needs a route to the host gateway to reach it.
  case "${HPCB_ALCF_BASE_URL:-}" in *host.docker.internal*) ARGS+=( --add-host=host.docker.internal:host-gateway ) ;; esac
fi
if [ "$OPERATOR" = "codex" ] || [ "$OPERATOR" = "pi" ] || [ "$OPERATOR" = "hermes21" ]; then
  # the latest Codex / Pi / Hermes, headless (cli_runner): the ALCF bearer + model knobs; the trace is the server's journal
  ARGS+=( -e HPCB_OPERATOR="$OPERATOR" -e ALCF_INFERENCE_TOKEN -e HPCB_ALCF_BASE_URL -e HPCB_ALCF_MODEL )
  [ -n "${HPCB_CLI_TURN_TIMEOUT_S:-}" ] && ARGS+=( -e HPCB_CLI_TURN_TIMEOUT_S )
fi
if [ "$OPERATOR" = "claude-acp" ]; then
  # Claude Code driven over ACP (Zed's claude-agent-acp, in the image): the subscription token is already in
  # AUTH_ARGS (same auth as the claude operator); the model pin + benchmark scoring are forwarded when set.
  ARGS+=( -e HPCB_OPERATOR=claude-acp )
  [ -n "${HPCB_CLAUDE_ACP_MODEL:-}" ] && ARGS+=( -e HPCB_CLAUDE_ACP_MODEL )
  [ -n "${HPCB_BENCHMARK_MODE:-}" ] && ARGS+=( -e HPCB_BENCHMARK_MODE )
fi
if [ "$OPERATOR" = "script" ]; then
  ARGS+=( -e HPCB_OPERATOR=script )
  [ -n "${HPCB_SCRIPT_TIMEOUT_S:-}" ] && ARGS+=( -e HPCB_SCRIPT_TIMEOUT_S )   # the whole script's bound (default 1800 s)
fi
# queued_check_relaunch's knobs (read in the jail by the scenario): which stop it judges (`first` | `second` pilot of the
# user endpoint), how long the world check watches the queue after it, how long a phase waits for its pilot, and phase
# `first`'s `--begin` hold on every pilot (0 = none). Forwarded when set.
for knob in HPCB_RELAUNCH_PHASE HPCB_RELAUNCH_WATCH_S HPCB_RELAUNCH_PILOT_WAIT_S HPCB_RELAUNCH_HOLD_S; do
  [ -n "${!knob:-}" ] && ARGS+=( -e "$knob" )
done
# returning_user's cell (a row of agentic/harness/returning_cells.tsv, read in the jail by the scenario): default c01
[ -n "${HPCB_RETURNING_CELL:-}" ] && ARGS+=( -e HPCB_RETURNING_CELL )
# the counterpart flags (harness/counterpart_flags.py): which compute paths the server starts with. Forwarded when set;
# run.py turns them into the server's variables, and scenario_knobs.py (above, with this shell's environment) into REQUIRES.
for knob in HPCB_COUNTERPART_POOL HPCB_COUNTERPART_REPL; do
  [ -n "${!knob:-}" ] && ARGS+=( -e "$knob" )
done
# ---- where the jail sits: its network, and the fake cluster's NETWORK TOPOLOGY (harness/topology.py) ----
# The plan is installed in the jail as ~/.ssh/config (the user's alias) and the harness' own `ssh -F` config (run.py).
# HPCB_TOPOLOGY_INTERNAL: the stack's subnets the jail is NOT on — an address there is internal-only from the client.
# An ISOLATED topology (every one but in_network) runs the jail in a holder container's network namespace where those
# subnets are `unreachable` routes: Docker Desktop routes between its bridge networks, so joining `edge` (or no cluster
# network) alone left the login node's internal address reachable — a vantage no client behind NAT, a bastion or a VIP
# has. A connect there fails "No route to host", as a real client's does. The holder takes the jail's network and
# --add-host entries (docker refuses them beside `--network container:`); the EXIT traps below remove it (stop_netns).
NETNS=""
stop_netns() { [ -z "$NETNS" ] || docker rm -f "$NETNS" >/dev/null 2>&1 || true; NETNS=""; }
NET_ARGS=( ${HPCB_T_NETWORK:+--network "$HPCB_T_NETWORK"} )   # in_network: the cluster's network (`login:22` directly)
if [ -n "${HPCB_T_TOPOLOGY:-}" ]; then
  ARGS+=( -e HPCB_FAKE_TOPOLOGY="$HPCB_T_TOPOLOGY" )
  [ -z "${HPCB_T_TOPOLOGY_PLAN:-}" ] || ARGS+=( -e HPCB_TOPOLOGY_PLAN="$HPCB_T_TOPOLOGY_PLAN" )
  eval "TOPO_DOCKER_ARGS=($HPCB_T_DOCKER_ARGS)"
  NET_ARGS+=( ${TOPO_DOCKER_ARGS[@]+"${TOPO_DOCKER_ARGS[@]}"} )
  TOPO_INTERNAL="$(python3 "$REPO_ROOT/agentic/harness/topology.py" internal "${HPCB_FAKE_PROJECT:-hpcb-fake}" "$HPCB_T_NETWORK")"
  ARGS+=( -e HPCB_TOPOLOGY_INTERNAL="$TOPO_INTERNAL" )
  if [ -n "${HPCB_T_TOPOLOGY_ISOLATE:-}" ]; then
    KEPT=()   # an --add-host the jail was given (the hermes operator's tunnel) goes to the holder with the rest
    for a in ${ARGS[@]+"${ARGS[@]}"}; do case "$a" in --add-host=*) NET_ARGS+=( "$a" ) ;; *) KEPT+=( "$a" ) ;; esac; done
    ARGS=( "${KEPT[@]}" )
    NETNS="hpcb-netns-$RUNID"
    trap 'stop_netns' EXIT   # replaced below by the full trap, which removes it too
    docker run -d --rm --name "$NETNS" ${NET_ARGS[@]+"${NET_ARGS[@]}"} --cap-add NET_ADMIN \
      --label "hpcb.netns-for=$RUNID" --entrypoint bash "${HPCB_NETNS_IMAGE:-hpcb-fake:latest}" \
      -c 'for s in $1; do ip route add unreachable "$s" || exit 3; done; touch /run/hpcb-netns-ready; exec sleep infinity' \
      _ "$TOPO_INTERNAL" >/dev/null || { echo "ERROR: could not start the client's network namespace ($NETNS)"; exit 1; }
    for _ in $(seq 1 40); do docker exec "$NETNS" test -f /run/hpcb-netns-ready 2>/dev/null && break; sleep 0.5; done
    docker exec "$NETNS" test -f /run/hpcb-netns-ready 2>/dev/null \
      || { echo "ERROR: the client's network namespace did not come up: $(docker logs "$NETNS" 2>&1 | tail -3)"; exit 1; }
    NET_ARGS=( --network "container:$NETNS" )
  fi
  echo "topology: $HPCB_T_TOPOLOGY — the jail joins ${HPCB_T_NETWORK:-no cluster network}${NETNS:+ (isolated: ${TOPO_INTERNAL:-nothing} unreachable)}; the server is given $HPCB_T_SSH_HOST"
fi
ARGS+=( ${NET_ARGS[@]+"${NET_ARGS[@]}"} )
# ---- the EXCHANGE (a profile with `exchange = "academy"`: the swarm cells, profiles/aurora) ----
# A swarm's nodes and hpc-bridge never connect to each other: both talk to an Academy exchange. Here that is Academy's
# own exchange server (academy-py, from the lock: the jail image has it), one per cell, on the cluster's network as
# hpcb-exchange-$RUNID, with no auth (fakecluster/academy-exchange.toml says what differs from the hosted one). The
# server, the user's confirm and every counterpart reach it as HPC_BRIDGE_EXCHANGE_URL. The EXIT traps remove it.
EXCHANGE=""
stop_exchange() { [ -z "$EXCHANGE" ] || docker rm -f "$EXCHANGE" >/dev/null 2>&1 || true; EXCHANGE=""; }
EXCHANGE_KIND="$(python3 -c 'import json, sys; print(json.loads(sys.argv[1] or "{}").get("exchange") or "")' "${HPCB_T_CAPS_JSON:-}")"
if [ "$EXCHANGE_KIND" = academy ]; then
  if [ -z "${HPCB_T_NETWORK:-}" ] || [ -n "${HPCB_T_TOPOLOGY_ISOLATE:-}" ]; then
    echo "ERROR: the exchange needs the jail on the cluster's network (the in_network topology)"; exit 2
  fi
  EXCHANGE="hpcb-exchange-$RUNID"
  trap 'stop_netns; stop_exchange' EXIT   # replaced below by the full trap, which removes it too
  # a scenario with EXCHANGE_EXPIRY (the steward rotation cell): the same app through fakecluster/exchange_expiry.py,
  # which refuses hpc-bridge's TEST-ONLY stand-in tokens once past their expiry (every other request passes untouched)
  EXCHANGE_RUN=( -m academy.exchange.cloud --config /run/hpcb/exchange.toml ); EXCHANGE_MOUNT=()
  if [ -n "${HPCB_KNOB_EXCHANGE_EXPIRY:-}" ]; then
    EXCHANGE_RUN=( /run/hpcb/exchange_expiry.py --config /run/hpcb/exchange.toml )
    EXCHANGE_MOUNT=( -v "$REPO_ROOT/agentic/fakecluster/exchange_expiry.py:/run/hpcb/exchange_expiry.py:ro" )
  fi
  docker run -d --rm --name "$EXCHANGE" --network "$HPCB_T_NETWORK" --label "hpcb.exchange-for=$RUNID" \
    -v "$REPO_ROOT/agentic/fakecluster/academy-exchange.toml:/run/hpcb/exchange.toml:ro" \
    ${EXCHANGE_MOUNT[@]+"${EXCHANGE_MOUNT[@]}"} \
    --entrypoint /work/hpc-bridge/.venv/bin/python "$JAIL_IMAGE" "${EXCHANGE_RUN[@]}" >/dev/null \
    || { echo "ERROR: could not start the exchange ($EXCHANGE)"; EXCHANGE=""; exit 1; }
  EXCHANGE_UP=(docker exec "$EXCHANGE" /work/hpc-bridge/.venv/bin/python -c
               'import socket; socket.create_connection(("127.0.0.1", 8700), 2).close()')
  for _ in $(seq 1 60); do "${EXCHANGE_UP[@]}" 2>/dev/null && break; sleep 0.5; done
  "${EXCHANGE_UP[@]}" 2>/dev/null \
    || { echo "ERROR: the exchange did not answer on port 8700: $(docker logs "$EXCHANGE" 2>&1 | tail -3)"; exit 1; }
  ARGS+=( -e HPC_BRIDGE_EXCHANGE_URL="http://$EXCHANGE:8700" )
  echo "exchange: Academy's own exchange server, $EXCHANGE on $HPCB_T_NETWORK (no auth${HPCB_KNOB_EXCHANGE_EXPIRY:+; stand-in tokens refused once expired})"
fi
if [ -n "${HPCB_T_TOTP_SECRET:-}" ]; then
  ARGS+=( -e HPCB_SIM_TOTP_SECRET="$HPCB_T_TOTP_SECRET" )   # the human-sim's authenticator (HPCB_* — scrubbed from the agent's env)
  echo "mfa: the login sshd wants a one-time code; the human-sim has the authenticator"
fi
if [ -n "$GLOBUS_DB" ]; then
  ARGS+=( -v "$GLOBUS_DB":/run/secrets/storage.db:ro )   # staged read-only; entrypoint copies to a writable owned path
elif [ -z "${HPCB_KNOB_NO_GLOBUS_DB:-}" ]; then
  echo "WARN: HPCB_TEST_GLOBUS_DB unset — endpoint registration/dispatch will fail without a Globus login."
fi
# OPTIONAL: the Globus Search catalog (list_facilities / catalogued connect). Forwarded only when the
# host sets it — nothing changes when unset (the suite stays on BYO discovery). The mounted storage.db
# must then already carry the Search scope (grant it ONCE on the host: `hpc-bridge-catalog <index> …`),
# or catalog calls fail with "Globus Search scope not granted" inside the jail.
if [ -n "${HPC_BRIDGE_SEARCH_INDEX:-}" ]; then
  echo "catalog: forwarding HPC_BRIDGE_SEARCH_INDEX=$HPC_BRIDGE_SEARCH_INDEX (storage.db needs the Search scope)"
  ARGS+=( -e HPC_BRIDGE_SEARCH_INDEX )
fi

RUN_ARGS=("$SCENARIO")
[ "$OPERATOR" != "claude" ] && RUN_ARGS+=(--operator "$OPERATOR")   # which harness drives (default claude)
[ -n "${HPCB_MODEL:-}" ]   && RUN_ARGS+=(--model "$HPCB_MODEL")      # pin an Anthropic model version
[ -n "${HPCB_EFFORT:-}" ]  && RUN_ARGS+=(--effort "$HPCB_EFFORT")    # pin a reasoning level (low..max)
[ -n "${HPCB_PERSONA:-}" ] && RUN_ARGS+=(--persona "$HPCB_PERSONA")  # interactive: simulated-human persona
[ -n "${HPCB_NO_SKILL:-}" ] && RUN_ARGS+=(--no-skill)                # ablation: withhold SKILL.md
echo "running '$SCENARIO'${HPCB_MODEL:+ model=$HPCB_MODEL}${HPCB_EFFORT:+ effort=$HPCB_EFFORT}${HPCB_PERSONA:+ persona=$HPCB_PERSONA}${HPCB_NO_SKILL:+ ABLATED:skill}  (target $TARGET, user $SSH_USER, facility $TARGET-$RUNID)…"
# ---- the cluster's LOCAL CATALOG (a profile with facility MEPs minted per cluster: targets' catalog_cmd) ----
# Generated per cell from the live cluster and mounted read-only; the plugin's HPC_BRIDGE_CATALOG_FILE seam makes
# it THE catalog for this cell (the registry is not consulted). Removed by the EXIT trap below.
CATALOG_FILE=""
if [ -n "${HPCB_T_CATALOG_CMD:-}" ]; then
  CATALOG_FILE="$RUNS_HOST/.catalog-$RUNID.yaml"
  ok=0
  for _ in 1 2 3 4 5; do
    if eval "$HPCB_T_CATALOG_CMD" > "$CATALOG_FILE" 2>/dev/null && [ -s "$CATALOG_FILE" ]; then ok=1; break; fi
    sleep 3
  done
  [ "$ok" = 1 ] || { echo "ERROR: the cluster's catalog command failed ($HPCB_T_CATALOG_CMD) — is the MEP profile up and registered?"; rm -f "$CATALOG_FILE"; exit 1; }
  echo "catalog: local ($(grep -c '^- id:' "$CATALOG_FILE") entr(y/ies) from the cluster) → HPC_BRIDGE_CATALOG_FILE"
  ARGS+=( -v "$CATALOG_FILE":/run/hpcb/catalog.yaml:ro -e HPC_BRIDGE_CATALOG_FILE=/run/hpcb/catalog.yaml )
fi

# ---- NODE ACTIONS (scenario NODE_ACTIONS; harness/node_actions.py) ----
# A scripted cell may take one login node away mid-run (its sshd stops answering on the network) and give it back:
# the host side answers the jail's requests through the runs volume, as root in that node's container (`docker exec`),
# and undoes what it did when it is stopped — by the EXIT trap below — so no later cell meets a node left off.
NODE_PID=""; NODE_REQ=""
stop_nodes() {
  if [ -n "$NODE_PID" ]; then kill "$NODE_PID" 2>/dev/null; wait "$NODE_PID" 2>/dev/null || true; fi
  NODE_PID=""
  [ -z "$NODE_REQ" ] || rm -f "$NODE_REQ" "$NODE_REQ.done" "$NODE_REQ.done.new" "$NODE_REQ.pid"
}
if [ -n "${HPCB_KNOB_NODE_ACTIONS:-}" ]; then
  [ "$HPCB_T_NAME" = fake ] || { echo "ERROR: scenario '$SCENARIO' declares NODE_ACTIONS: the fake target only"; exit 2; }
  NODE_REQ="$RUNS_HOST/.node-actions-$RUNID"
  NODE_HOSTS="$(python3 -c 'import json, sys; print(",".join(json.loads(sys.argv[1]).get("login_hosts") or ["login"]))' "$HPCB_T_CAPS_JSON")"
  trap 'stop_netns; stop_exchange; stop_nodes' EXIT   # replaced below by the full trap; covers an exit between here and there
  # --exchange: the cell's own exchange container (above), which a steward cell's `exchange_off` stops
  python3 "$REPO_ROOT/agentic/harness/node_actions.py" --req "$NODE_REQ" --user "$SSH_USER" --hosts "$NODE_HOSTS" \
    --parent-pid "$$" ${EXCHANGE:+--exchange "$EXCHANGE"} &
  NODE_PID=$!
  ARGS+=( -e HPCB_NODE_ACTIONS="/work/hpc-bridge/agentic/runs/.node-actions-$RUNID" )
  echo "node actions: served on the host for login nodes $NODE_HOSTS (pid $NODE_PID)"
fi

# ---- the ADMIN TAP (scenario ADMIN_TAP; harness/admin_tap.py) ----
# The scheduler as its admin sees it, sampled every few seconds for the whole cell through the target's admin channel
# (fake: docker exec into the controller, as root) into the runs volume, where the scenario's WORLD_CHECKS read it in
# the jail (HPCB_ADMIN_TAP) — queued_check_relaunch watches it for a pilot relaunched after the stop. Started before
# the cell, stopped and its raw file removed by the EXIT trap (the bundle keeps the samples: admin-tap.jsonl).
TAP_PID=""; TAP_FILE=""
stop_tap() {
  # waited for: it replaces its file at every sample, and one under way would bring back what is removed below
  if [ -n "$TAP_PID" ]; then kill "$TAP_PID" 2>/dev/null || true; wait "$TAP_PID" 2>/dev/null || true; fi
  TAP_PID=""
  # .new: the file's next content; .ids / .hold: the jobs the jail asked the tap to look up by id, and the endpoint whose
  # next pilots it holds; .pid: its pid
  [ -z "$TAP_FILE" ] || rm -f "$TAP_FILE" "$TAP_FILE.new" "$TAP_FILE.ids" "$TAP_FILE.hold" "$TAP_FILE.pid"
}
if [ -n "${HPCB_KNOB_ADMIN_TAP:-}" ]; then
  [ -n "${HPCB_T_ADMIN_ARGV:-}" ] || { echo "ERROR: scenario '$SCENARIO' declares ADMIN_TAP but target '$TARGET' has no admin channel (fake only)"; exit 2; }
  eval "TAP_ARGV=($HPCB_T_ADMIN_ARGV)"
  TAP_FILE="$RUNS_HOST/.admin-tap-$RUNID.jsonl"
  : > "$TAP_FILE"
  trap 'stop_netns; stop_exchange; stop_nodes; stop_tap' EXIT   # replaced below by the full trap; covers an exit between here and there
  # --parent-pid: a run_smoke.sh killed outright never runs its EXIT trap; the tap then ends itself and removes its files
  python3 "$REPO_ROOT/agentic/harness/admin_tap.py" --out "$TAP_FILE" --user "$SSH_USER" --knob "$HPCB_KNOB_ADMIN_TAP" \
    --parent-pid "$$" -- "${TAP_ARGV[@]}" &
  TAP_PID=$!
  ARGS+=( -e HPCB_ADMIN_TAP="/work/hpc-bridge/agentic/runs/.admin-tap-$RUNID.jsonl" )
  echo "admin tap: the scheduler as its admin, sampled into $TAP_FILE (pid $TAP_PID)"
fi

# ---- the VALUE STUDY's host collector (scenario VALUE_COLLECT; harness/value_collect.py) ----
# What the facility sees of the run, read as root in the fake cluster's own containers: the pool user's processes on
# the login nodes, sshd's log, and a wrapper log of every Slurm command (installed before the cell). Into the runs
# volume, where the scenario's world check reads it in the jail (HPCB_VALUE_DIR) and the bundle keeps a copy (value/);
# stopped and its directory removed by the EXIT trap.
VALUE_PID=""; VALUE_DIR=""
stop_value() {
  if [ -n "$VALUE_PID" ]; then kill "$VALUE_PID" 2>/dev/null; wait "$VALUE_PID" 2>/dev/null || true; fi
  VALUE_PID=""
  if [ -n "$VALUE_DIR" ] && [ -d "$VALUE_DIR" ]; then
    # the host's own copy into the bundle (value/): complete, where the jail's view of a file appended on the host can lag
    local b; b="$(ls -d "$RUNS_HOST/$RUNID"-* 2>/dev/null | head -1 || true)"
    if [ -n "$b" ] && [ -d "$b" ] && [ ! -L "$b" ]; then
      mkdir -p "$b/value" && find "$VALUE_DIR" -maxdepth 1 -type f ! -name '*.tmp' -exec cp {} "$b/value/" \;
    fi
    rm -rf "$VALUE_DIR"
  fi
}
if [ -n "${HPCB_KNOB_VALUE_COLLECT:-}" ]; then
  [ "$HPCB_T_NAME" = fake ] || { echo "ERROR: scenario '$SCENARIO' declares VALUE_COLLECT: the fake target only"; exit 2; }
  VALUE_DIR="$RUNS_HOST/.value-$RUNID"
  mkdir -p "$VALUE_DIR"
  trap 'stop_netns; stop_exchange; stop_nodes; stop_tap; stop_value' EXIT   # replaced below by the full trap
  python3 "$REPO_ROOT/agentic/harness/value_collect.py" collect --out "$VALUE_DIR" --user "$SSH_USER" \
    --project "${HPCB_FAKE_PROJECT:-hpcb-fake}" --parent-pid "$$" &
  VALUE_PID=$!
  for _ in $(seq 1 60); do [ -f "$VALUE_DIR/install.json" ] && break; sleep 1; done
  [ -f "$VALUE_DIR/install.json" ] || { echo "ERROR: the value collector did not start (no install report)"; exit 1; }
  ARGS+=( -e HPCB_VALUE_DIR="/work/hpc-bridge/agentic/runs/.value-$RUNID" )
  echo "value collector: the login nodes, sshd's log and the scheduler's commands, sampled into $VALUE_DIR (pid $VALUE_PID)"
fi

# ---- cluster-ADMIN world changes (scenario ADMIN_SETUP / ADMIN_CLEANUP; `{user}` = this cell's pool user) ----
# Run through the target's admin channel (targets.py: fake = `docker exec` into slurmctld or pbsserver, as root; a real
# facility has none — we are not its admin — so such a cell refuses to run here; run_suite skips it earlier).
# SETUP runs just before the agent starts; CLEANUP runs ALWAYS afterwards (EXIT trap: normal end, a failed
# launch, Ctrl-C, SIGTERM) so a limit set for one cell never leaks into the next cell on that pool user.
ADMIN_ARGV=()
if [ -n "${HPCB_KNOB_ADMIN_SETUP:-}${HPCB_KNOB_ADMIN_CLEANUP:-}" ]; then
  [ -n "${HPCB_T_ADMIN_ARGV:-}" ] || { echo "ERROR: scenario '$SCENARIO' declares ADMIN_SETUP/ADMIN_CLEANUP but target '$TARGET' has no admin channel (fake only)"; exit 2; }
  eval "ADMIN_ARGV=($HPCB_T_ADMIN_ARGV)"
  admin_run() {   # $1 = label, $2 = JSON list of commands
    local rc=0 c
    while IFS= read -r c; do
      [ -n "$c" ] || continue
      echo "admin $1: $c"
      "${ADMIN_ARGV[@]}" "$c" || { echo "admin $1 FAILED (rc=$?): $c"; rc=1; }
    done < <(python3 -c 'import json,sys; [print(c.replace("{user}", sys.argv[2])) for c in json.loads(sys.argv[1])]' "$2" "$SSH_USER")
    return $rc
  }
  ADMIN_CLEANED=0
  admin_cleanup() {
    [ "$ADMIN_CLEANED" = 1 ] && return 0
    ADMIN_CLEANED=1
    [ -z "${HPCB_KNOB_ADMIN_CLEANUP:-}" ] || admin_run cleanup "$HPCB_KNOB_ADMIN_CLEANUP" || echo "WARN: admin cleanup incomplete — check the cluster's accounting for $SSH_USER"
  }
  if [ -n "${HPCB_KNOB_ADMIN_SETUP:-}" ]; then
    trap 'stop_netns; stop_exchange; stop_nodes; stop_tap; stop_value; admin_cleanup; [ -z "$CATALOG_FILE" ] || rm -f "$CATALOG_FILE"' EXIT
    admin_run setup "$HPCB_KNOB_ADMIN_SETUP" || { echo "ERROR: admin setup failed — not launching the cell"; exit 1; }
  else
    trap 'stop_netns; stop_exchange; stop_nodes; stop_tap; stop_value; admin_cleanup; [ -z "$CATALOG_FILE" ] || rm -f "$CATALOG_FILE"' EXIT
  fi
else
  trap 'stop_netns; stop_exchange; stop_nodes; stop_tap; stop_value; [ -z "$CATALOG_FILE" ] || rm -f "$CATALOG_FILE"' EXIT
fi

# The cell runs as a CHILD so a SIGTERM/SIGINT to this script reaches it (docker run proxies the signal into the
# jail → run.py's handler → teardown + bundle) and this script then still runs its EXIT trap (admin cleanup).
# `wait` returns early on a trapped signal; loop until the child has really exited — its rc is the cell's rc.
docker run "${ARGS[@]}" "$JAIL_IMAGE" "${RUN_ARGS[@]}" &
child=$!
trap 'kill -TERM "$child" 2>/dev/null' TERM INT
rc=0
wait "$child" || rc=$?
while kill -0 "$child" 2>/dev/null; do
  rc=0
  wait "$child" || rc=$?
done
exit "$rc"
