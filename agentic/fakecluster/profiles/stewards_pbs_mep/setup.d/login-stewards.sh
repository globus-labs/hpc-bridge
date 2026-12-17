#!/usr/bin/env bash
# `stewards_pbs_mep` overlay, login node (sourced as root after pbs_mep's login-pbsmep.sh; the entrypoint runs
# `set -euo pipefail`, so every step that may fail is guarded). The node program's venv (academy-py with the node
# constraints, from PyPI ON THE LOGIN NODE) laid on the mapped account's facility home (shared /home), in the background
# with its own log: a facility block's lay-down task (hpc_bridge.stewards.lay_down_soon) then finds it ready — its
# `.ready` marker saying what it was built for, as node_install.venv_tag() does — and builds nothing on a compute node.
# The product's install reads `venv/.ready`, so a venv built here as `venv` itself is as good as its own `venv-<id>`
# link (it moves such a directory aside only when it builds another). Idempotent. The constraints, and the academy pin
# in them, are the package's own: profile.toml's [repo_files] has profile.py copy src/hpc_bridge/node_constraints.txt
# into the merged profile.
set -u
MEPUSER=hpcbmep
d="/home/$MEPUSER/.hpc-bridge/counterpart"
c=/etc/hpcb/profile/node_constraints.txt
(
  # node_install.venv_tag(): the academy pin (node_install.ACADEMY, the constraints' own line) and the first 16 hex of
  # the constraints' sha256
  a=$(grep -m1 '^academy-py==' "$c" | cut -d' ' -f1) || a=""
  h=$(sha256sum "$c" | cut -c1-16) || h=""
  tag="$a $h"
  su - "$MEPUSER" -c "mkdir -p '$d' && chmod 700 '$d' && { [ \"\$(cat '$d/venv/.ready' 2>/dev/null)\" = '$tag' ] || \
    { rm -rf '$d/venv' && cp '$c' '$d/constraints.txt' && uv venv '$d/venv' --python '>=3.10' -q && \
    uv pip install -q --python '$d/venv/bin/python' -c '$d/constraints.txt' '$a' && \
    printf '%s\n' '$tag' > '$d/venv/.ready'; }; }" >/var/log/hpcb-stewards-venv.log 2>&1 \
    || echo "[stewards_pbs_mep] WARNING: the node program's venv for $MEPUSER was not built (see the log)" \
       >>/var/log/hpcb-stewards-venv.log
) &
true
