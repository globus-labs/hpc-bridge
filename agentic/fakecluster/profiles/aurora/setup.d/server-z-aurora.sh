#!/usr/bin/env bash
# `aurora` overlay, server: the third node and Aurora's `capacity` queue. Idempotent. Named `z` so it runs after
# server-polaris.sh (setup.d/<role>-*.sh run in sorted order), whose filesystems rule it keeps: the queuejob hook holds
# a job that names no filesystems, so an Aurora job asks `-l filesystems=home:flare`. The server offers no list of
# filesystems, here or in polaris: polaris's own `set server resources_available.filesystems = home,eagle,grand` is a
# qmgr syntax error (an unquoted comma starts the next attribute) that its `|| true` hides.
# Sourced by entrypoint-pbs.sh under `set -euo pipefail`: a qmgr line that fails stops the server's setup, and says
# which line it was.
aurora_qmgr() {  # aurora_qmgr <qmgr command>
  /opt/pbs/bin/qmgr -c "$1" || { echo "[aurora] ERROR: qmgr -c '$1' failed" >&2; return 1; }
}
# c3, as server.sh registers c1 and c2 (it waits for the server first)
for _ in $(seq 1 60); do
  if /opt/pbs/bin/qmgr -c "create node c3" >/dev/null 2>&1 || /opt/pbs/bin/qmgr -c "list node c3" >/dev/null 2>&1; then
    break
  fi
  sleep 2
done
aurora_qmgr "set node c3 resources_available.ncpus = 4"
# Aurora's queue for small multi-node jobs: at most 16 nodes a job, 2 running per user, up to 168 h. (Aurora has no
# default queue for small jobs; `workq` stays this cluster's default, for the PBS base's own cells.)
/opt/pbs/bin/qmgr -c "list queue capacity" >/dev/null 2>&1 || aurora_qmgr "create queue capacity queue_type=execution"
aurora_qmgr "set queue capacity enabled = true"
aurora_qmgr "set queue capacity started = true"
aurora_qmgr "set queue capacity resources_max.walltime = 168:00:00"
aurora_qmgr "set queue capacity resources_default.walltime = 01:00:00"
aurora_qmgr "set queue capacity resources_max.nodect = 16"
aurora_qmgr "set queue capacity max_run = [u:PBS_GENERIC=2]"
echo "[aurora] queue capacity (16 nodes, 2 running per user, 168 h); nodes: $(/opt/pbs/bin/pbsnodes -a 2>/dev/null | awk '/^[a-z]/{printf "%s ", $1}')"
