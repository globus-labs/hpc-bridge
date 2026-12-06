#!/usr/bin/env bash
# `aurora` overlay, mom: sshd on every compute node. A swarm's job starts a counterpart on each of its other nodes over
# ssh from its first (Aurora's way, swarm_sched.LAUNCHERS["ssh"]), as the pool user, with the key login-aurora.sh puts
# in the shared home. The same sshd drop-in as the login node (keys only, pool users only).
/usr/sbin/sshd -e || echo "[aurora] WARNING: sshd did not start on $(hostname): a swarm's other nodes cannot be reached"
