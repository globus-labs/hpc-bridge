#!/usr/bin/env bash
# `aurora` overlay, server: the third node, Aurora's `flare` filesystem and its `capacity` queue. Idempotent. Named
# `z` so it runs after server-polaris.sh (setup.d/<role>-*.sh run in sorted order), whose filesystems list it extends.
set -u
Q=/opt/pbs/bin/qmgr
# c3, as server.sh registers c1 and c2 (it waits for the server first)
for _ in $(seq 1 60); do
  if $Q -c "create node c3" >/dev/null 2>&1 || $Q -c "list node c3" >/dev/null 2>&1; then
    $Q -c "set node c3 resources_available.ncpus = 4" >/dev/null 2>&1 || true
    break
  fi
  sleep 2
done
# Aurora's jobs ask -l filesystems=home:flare
$Q -c "set server resources_available.filesystems = home,eagle,grand,flare" >/dev/null 2>&1 || true
# Aurora's queue for small multi-node jobs: at most 16 nodes a job, 2 running per user, up to 168 h
$Q -c "create queue capacity queue_type=execution" >/dev/null 2>&1 || true
$Q -c "set queue capacity enabled = true" ; $Q -c "set queue capacity started = true"
$Q -c "set queue capacity resources_max.walltime = 168:00:00"
$Q -c "set queue capacity resources_default.walltime = 01:00:00"
$Q -c "set queue capacity resources_max.nodect = 16"
$Q -c "set queue capacity max_run = [u:PBS_GENERIC=2]"
echo "[aurora] queue capacity (16 nodes, 2 running per user, 168 h); filesystems home,eagle,grand,flare; nodes: $(/opt/pbs/bin/pbsnodes -a 2>/dev/null | awk '/^[a-z]/{printf "%s ", $1}')"
