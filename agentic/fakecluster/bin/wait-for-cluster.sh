#!/usr/bin/env bash
# Block until the fake cluster is usable: its compute nodes idle (each facility's, where it has several), `sacct` answers
# (slurmdbd wired), and sshd on the login node accepts the test key. Exit non-zero after ~3 min.
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
# shellcheck disable=SC1091
source "$HERE/bin/compose_files.sh" "$@"   # --profile: the node count and login hosts to wait for
KEY="${HPCB_FAKE_KEY:-$HOME/.ssh/hpcb-fake}"
PORT="${HPCB_FAKE_SSH_PORT:-2222}"
PORT2="${HPCB_FAKE_SSH_PORT2:-2223}"
USER_="${HPCB_FAKE_USER:-hpcbridge-test-00}"
DEADLINE=$(( $(date +%s) + ${HPCB_FAKE_WAIT_S:-180} ))
[ -n "${PROFILE_CATALOG_CMD:-}" ] && DEADLINE=$(( DEADLINE + 240 ))   # a MEP profile installs + registers two managers
cd "$HERE"

say() { echo "wait-for-cluster: $*"; }
left() { echo $(( DEADLINE - $(date +%s) )); }

if [ "${PROFILE_SCHEDULER:-slurm}" = pbs ]; then
  say "waiting for $PROFILE_NODES free PBS nodes (profile $PROFILE)…"
  until [ "$("${COMPOSE[@]}" exec -T login bash -lc 'pbsnodes -a 2>/dev/null' | grep -c 'state = free' | tr -d '[:space:]')" = "$PROFILE_NODES" ]; do
    [ "$(left)" -gt 0 ] || { say "TIMEOUT — pbsnodes:"; "${COMPOSE[@]}" exec -T login bash -lc 'pbsnodes -a' || true; "${COMPOSE[@]}" logs --tail=30 pbsserver c1 c2; exit 1; }
    sleep 2
  done
  say "nodes: $("${COMPOSE[@]}" exec -T login bash -lc 'pbsnodes -a' | awk '/^[a-z]/{n=$1} /state = /{printf "%s:%s ", n, $3}')"
  say "waiting for the queues (qstat -Q)…"
  until "${COMPOSE[@]}" exec -T login bash -lc 'qstat -Q' >/dev/null 2>&1; do
    [ "$(left)" -gt 0 ] || { say "TIMEOUT — pbsserver logs:"; "${COMPOSE[@]}" logs --tail=30 pbsserver; exit 1; }
    sleep 2
  done
  say "queues: $("${COMPOSE[@]}" exec -T login bash -lc 'qstat -Q' | awk 'NR>2{printf "%s ", $1}')"
else
  for site in $PROFILE_FACILITIES; do   # each facility by its own login node (one, but for the `tandem` profile)
    login="${site%:*}" nodes="${site##*:}" of="${site%:*}" && of="${of#login}"
    say "waiting for $nodes idle compute nodes (profile $PROFILE, $login)…"
    until [ "$("${COMPOSE[@]}" exec -T "$login" sinfo -h -N -o '%N %t' 2>/dev/null | sort -u | grep -c ' idle$' | tr -d '[:space:]')" = "$nodes" ]; do
      [ "$(left)" -gt 0 ] || { say "TIMEOUT — sinfo:"; "${COMPOSE[@]}" exec -T "$login" sinfo -N -l || true; "${COMPOSE[@]}" logs --tail=30 "slurmctld$of" c1 c2; exit 1; }
      sleep 2
    done
    say "nodes: $("${COMPOSE[@]}" exec -T "$login" sinfo -h -N -o '%N:%t:%P' | tr '\n' ' ')"

    say "waiting for accounting (sacct, $login)…"
    until "${COMPOSE[@]}" exec -T "$login" sacct -n -X >/dev/null 2>&1; do
      [ "$(left)" -gt 0 ] || { say "TIMEOUT — slurmdbd logs:"; "${COMPOSE[@]}" logs --tail=30 "slurmdbd$of"; exit 1; }
      sleep 2
    done
    say "sacct answers"
  done
fi

say "waiting for sshd (port $PORT, user $USER_)…"
SSH=(ssh -p "$PORT" -i "$KEY" -o IdentitiesOnly=yes -o BatchMode=yes -o ConnectTimeout=3
     -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o LogLevel=ERROR "$USER_@localhost")
until "${SSH[@]}" true 2>/dev/null; do
  [ "$(left)" -gt 0 ] || { say "TIMEOUT — login logs:"; "${COMPOSE[@]}" logs --tail=30 login; exit 1; }
  sleep 2
done
say "ssh OK: $("${SSH[@]}" 'echo "$(whoami)@$(hostname -f) uid=$(id -u) home=$HOME python=$(python3 --version) uv=$(uv --version)"')"
# the pool user must be able to WRITE its home: a key login alone passed a half-made, root-owned home (f2b, 2026-10-23)
until "${SSH[@]}" 't=$HOME/.hpcb-write-check; : > "$t" && rm -f "$t"' 2>/dev/null; do
  [ "$(left)" -gt 0 ] || { say "TIMEOUT — $USER_ cannot write its home: $("${SSH[@]}" 'ls -ld "$HOME"' 2>&1)"; exit 1; }
  sleep 2
done
if [ "$(echo "$PROFILE_LOGIN_HOSTS" | wc -w | tr -d ' ')" -ge 2 ]; then
  SSH2=("${SSH[@]/-p $PORT/-p $PORT2}")
  SSH2=(ssh -p "$PORT2" -i "$KEY" -o IdentitiesOnly=yes -o BatchMode=yes -o ConnectTimeout=3
        -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o LogLevel=ERROR "$USER_@localhost")
  read -r _ second _ <<<"$PROFILE_LOGIN_HOSTS"
  second="${second%%.*}"   # its compose service has the host's short name (login02, login-b)
  say "waiting for the second login node (port $PORT2)…"
  until "${SSH2[@]}" true 2>/dev/null; do
    [ "$(left)" -gt 0 ] || { say "TIMEOUT — $second logs:"; "${COMPOSE[@]}" logs --tail=30 "$second"; exit 1; }
    sleep 2
  done
  say "ssh OK: $("${SSH2[@]}" 'echo "$(whoami)@$(hostname -f)"')  (round-robin name: login)"
fi
if [ -n "${TOPOLOGY_SERVICE:-}" ]; then
  # the topology's own way in (bastion's sshd, the vip's proxy to sshd): an SSH banner through it, read from the login
  # node, which shares the cluster network with it
  say "waiting for the $TOPOLOGY topology's $TOPOLOGY_SERVICE (an SSH banner on :22)…"
  until "${COMPOSE[@]}" exec -T login bash -c "exec 3<>/dev/tcp/$TOPOLOGY_SERVICE/22 && timeout 5 head -c 4 <&3" 2>/dev/null \
      | grep -q '^SSH-'; do
    [ "$(left)" -gt 0 ] || { say "TIMEOUT — $TOPOLOGY_SERVICE logs:"; "${COMPOSE[@]}" logs --tail=30 "$TOPOLOGY_SERVICE"; exit 1; }
    sleep 2
  done
  say "$TOPOLOGY_SERVICE answers with sshd's banner"
fi
if [ -n "${PROFILE_CATALOG_CMD:-}" ]; then
  say "waiting for the facility MEP(s) to register (catalog: $PROFILE_CATALOG_CMD)…"
  until out="$(eval "$PROFILE_CATALOG_CMD" 2>/dev/null)" && [ -n "$out" ]; do
    [ "$(left)" -gt 0 ] || { say "TIMEOUT — MEP logs:"; "${COMPOSE[@]}" exec -T login sh -c 'tail -n 30 /var/log/hpcb-mep-*.log' || true; exit 1; }
    sleep 3
  done
  say "MEP catalog: $(echo "$out" | grep -E '^- id:|compute_mep_uuid' | tr -s ' \n' ' ')"
fi
say "READY"
