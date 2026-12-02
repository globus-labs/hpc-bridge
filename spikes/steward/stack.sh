#!/usr/bin/env bash
# Steward spikes (A2, A5-A7): the side stacks, the steward's venv on the nodes, and "our side" (the exchange and the
# collector) as containers. Never touches the hpcb-fake stack: every compose call carries its own -p project.
#
#   spikes/steward/stack.sh up    [slurm|pbs]   # the cluster (NO --build, NO pull: the local images only)
#   spikes/steward/stack.sh nodes [slurm|pbs]   # the steward venv + steward.py in the pool user's facility home
#   spikes/steward/stack.sh ours                # venv volume for the exchange + collector (hpcb-steward_ours)
#   spikes/steward/stack.sh exchange [publish]  # the exchange (auth OFF), on $EX_NET; publish = 127.0.0.1:$EX_PORT
#   spikes/steward/stack.sh collector [url]     # the collector agent; its id lands in $OUT/collector.id
#   spikes/steward/stack.sh conf <slurm|pbs> <facility> <exchange url> [hb_s] [exchange_hb_s]   # steward.json on a stack
#   spikes/steward/stack.sh down                # remove our containers + volume, then down.sh --wipe on both projects
#
# Env: OUT (host dir for the collector's events), EX_PORT (18700), EX_NET (hpcb-steward_default; A6: hpcb-steward_ours),
#      EX_TAP=1 (A7: the exchange with exchange_tap.py's middleware).
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO="$(cd "$HERE/../.." && pwd)"
FC="$REPO/agentic/fakecluster"
OUT="${OUT:?set OUT to a host directory for the collector output}"
EX_PORT="${EX_PORT:-18700}"
EX_NET="${EX_NET:-hpcb-steward_default}"   # A6: hpcb-steward_ours, a network of our own no facility is on
USER_="hpcbridge-test-00"
IMG="hpcb-fake:latest"
OURS_VOL="hpcb-steward_ours"
SW_DIR="/home/$USER_/.hpc-bridge/steward"

proj() { case "$1" in slurm) echo hpcb-steward ;; pbs) echo hpcb-steward-pbs ;; *) echo "unknown stack $1" >&2; exit 2 ;; esac; }
port() { case "$1" in slurm) echo 2262 ;; pbs) echo 2264 ;; esac; }
profile() { case "$1" in slurm) echo default ;; pbs) echo pbs ;; esac; }
login() { echo "$(proj "$1")-login-1"; }

compose_env() {   # sets COMPOSE for stack $1 (the fake cluster's own resolver, with our project and port)
  export HPCB_FAKE_PROJECT; HPCB_FAKE_PROJECT="$(proj "$1")"
  export HPCB_FAKE_SSH_PORT; HPCB_FAKE_SSH_PORT="$(port "$1")"
  export HPCB_FAKE_KEY_PUB="$HOME/.ssh/hpcb-fake.pub"
  # shellcheck disable=SC1091
  source "$FC/bin/compose_files.sh" --profile "$(profile "$1")"
}

case "${1:-}" in
  up)
    s="${2:-slurm}"; compose_env "$s"
    [ -f "$HOME/.ssh/hpcb-fake" ] || { echo "no ~/.ssh/hpcb-fake (run the fake cluster's up.sh once)" >&2; exit 1; }
    ( cd "$FC" && "${COMPOSE[@]}" up -d --no-build --pull never --remove-orphans )
    "$FC/bin/wait-for-cluster.sh" --profile "$(profile "$s")"
    ;;
  nodes)
    s="${2:-slurm}"; c="$(login "$s")"
    py=/usr/bin/python3.12; [ "$s" = pbs ] && py=/usr/bin/python3
    docker exec -u "$USER_" "$c" bash -lc "set -e; mkdir -p $SW_DIR; chmod 700 $SW_DIR
      if [ ! -x $SW_DIR/venv/bin/python ]; then
        export UV_PYTHON_DOWNLOADS=never
        uv venv -q $SW_DIR/venv --python $py
        VIRTUAL_ENV=$SW_DIR/venv uv pip install -q academy-py==1.0.0
      fi
      $SW_DIR/venv/bin/python -c 'import academy, sys; print(\"steward venv:\", academy.__version__, sys.version.split()[0])'"
    docker exec -i -u "$USER_" "$c" bash -c "cat > $SW_DIR/steward.py" < "$HERE/steward.py"
    ;;
  ours)
    docker volume inspect "$OURS_VOL" >/dev/null 2>&1 || docker volume create "$OURS_VOL" >/dev/null
    docker run --rm -v "$OURS_VOL:/opt/ours" --entrypoint bash "$IMG" -lc '
      set -e; export UV_PYTHON_DOWNLOADS=never
      [ -x /opt/ours/venv/bin/python ] || { uv venv -q /opt/ours/venv --python /usr/bin/python3.12;
        VIRTUAL_ENV=/opt/ours/venv uv pip install -q academy-py==1.0.0; }
      /opt/ours/venv/bin/python -c "import academy; print(\"ours venv:\", academy.__version__)"'
    ;;
  exchange)
    docker rm -f hpcb-steward-ex >/dev/null 2>&1 || true
    [ "$EX_NET" = hpcb-steward_default ] || docker network inspect "$EX_NET" >/dev/null 2>&1 \
      || docker network create "$EX_NET" >/dev/null
    pub=(); [ "${2:-}" = publish ] && pub=(-p "127.0.0.1:$EX_PORT:8700")
    tap="${EX_TAP:-}"   # A7: run the tap (exchange_tap.py) instead of the plain exchange
    cmd=(-m academy.exchange.cloud --config /spike/exchange.toml)
    [ -n "$tap" ] && cmd=(/spike/exchange_tap.py --config /spike/exchange.toml --tap /out/tap)
    docker run -d --name hpcb-steward-ex --network "$EX_NET" --network-alias exchange ${pub[@]+"${pub[@]}"} \
      -v "$OURS_VOL:/opt/ours:ro" -v "$HERE:/spike:ro" -v "$OUT:/out" \
      --entrypoint /opt/ours/venv/bin/python "$IMG" "${cmd[@]}" >/dev/null
    for _ in $(seq 50); do docker exec hpcb-steward-ex bash -c '</dev/tcp/127.0.0.1/8700' 2>/dev/null && break; sleep 0.2; done
    echo "exchange up (container hpcb-steward-ex${2:+, published 127.0.0.1:$EX_PORT})"
    ;;
  collector)
    url="${2:-http://exchange:8700}"
    docker rm -f hpcb-steward-col >/dev/null 2>&1 || true
    rm -f "$OUT/collector.id"
    docker run -d --name hpcb-steward-col --network "$EX_NET" \
      -v "$OURS_VOL:/opt/ours:ro" -v "$HERE:/spike:ro" -v "$OUT:/out" \
      --entrypoint /opt/ours/venv/bin/python "$IMG" /spike/collector.py --exchange "$url" --out /out >/dev/null
    for _ in $(seq 100); do [ -s "$OUT/collector.id" ] && break; sleep 0.1; done
    echo "collector up: $(cat "$OUT/collector.id")"
    ;;
  conf)
    s="$2"; fac="$3"; url="$4"; hb="${5:-10}"; exhb="${6:-30}"
    col="$(cat "$OUT/collector.id")"
    printf '{"exchange": "%s", "collector": "%s", "facility": "%s", "hb_s": %s, "exchange_hb_s": %s}\n' \
      "$url" "$col" "$fac" "$hb" "$exhb" | docker exec -i -u "$USER_" "$(login "$s")" bash -c "cat > $SW_DIR/steward.json"
    ;;
  down)
    docker rm -f hpcb-steward-ex hpcb-steward-col >/dev/null 2>&1 || true
    docker volume rm "$OURS_VOL" >/dev/null 2>&1 || true
    docker network rm hpcb-steward_ours >/dev/null 2>&1 || true
    for s in slurm pbs; do
      HPCB_FAKE_PROJECT="$(proj "$s")" HPCB_FAKE_SSH_PORT="$(port "$s")" \
        "$FC/bin/down.sh" --profile "$(profile "$s")" --wipe
    done
    ;;
  *) sed -n '2,13p' "$0"; exit 2 ;;
esac
