#!/usr/bin/env bash
# Runs as the non-root 'agent' user (Claude Code refuses --dangerously-skip-permissions
# under root). Stages the injected — root-owned, read-only — scoped credentials into
# agent-owned copies with the perms their consumers demand, then runs the scenario.
set -euo pipefail

# SSH key: ssh rejects a private key it can't own / that others could read. Copy to an
# owned 0600 file and re-point the var the MCP server reads.
if [ -n "${HPC_BRIDGE_SSH_KEY:-}" ] && [ -f "$HPC_BRIDGE_SSH_KEY" ]; then
  mkdir -p "$HOME/.ssh" && chmod 700 "$HOME/.ssh"
  install -m 600 "$HPC_BRIDGE_SSH_KEY" "$HOME/.ssh/test_key"
  export HPC_BRIDGE_SSH_KEY="$HOME/.ssh/test_key"
fi

# Globus storage.db: the SDK opens it read-write (token refresh), so copy the mounted
# read-only db into a writable, owned location under HPC_BRIDGE_USER_DIR.
if [ -n "${HPC_BRIDGE_USER_DIR:-}" ]; then
  mkdir -p "$HPC_BRIDGE_USER_DIR"
  [ -f /run/secrets/storage.db ] && install -m 600 /run/secrets/storage.db "$HPC_BRIDGE_USER_DIR/storage.db"
fi

# Run the scenario, then harvest the CLI's NATIVE session transcripts (the operator's AND the
# human-sim's — both actors) into the run's provenance bundle before the container dies.
# `docker stop` sends SIGTERM to PID 1 (this script). Forward it to run.py, whose handler turns it into a
# KeyboardInterrupt so its `finally` still tears the endpoint down and writes the bundle (run_smoke.sh gives
# it --stop-timeout 120). Without this the jail died silently and stranded the endpoint (review 2026-09-05).
python -m agentic.harness.run "$@" &
child=$!
trap 'kill -TERM "$child" 2>/dev/null' TERM INT
rc=0
wait "$child" || rc=$?
# `wait` returns as soon as a trapped signal arrives (rc 143), BEFORE the child has finished: exiting here killed
# the container — and run.py's teardown with it (live 2026-09-05: the block and endpoint were left behind, no
# bundle). Wait again until the child has really exited; its own rc is the run's rc.
while kill -0 "$child" 2>/dev/null; do
  rc=0
  wait "$child" || rc=$?
done
if [ -n "${HPCB_RUNS_DIR:-}" ] && [ -n "${HPCB_RUNID:-}" ]; then
  # `|| true` guards set -e/pipefail: when the bundle dir doesn't exist (provenance write
  # failed), a bare failing ls|head aborted the script HERE and replaced run.py's rc with
  # ls's — reporting a passing run as failed (found in review).
  d=$(ls -d "$HPCB_RUNS_DIR/$HPCB_RUNID"-* 2>/dev/null | head -1 || true)
  if [ -n "$d" ] && [ -d "$HOME/.claude/projects" ]; then
    cp -r "$HOME/.claude/projects" "$d/claude-session" 2>/dev/null || true
  fi
fi
exit "$rc"
