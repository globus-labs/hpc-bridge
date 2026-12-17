#!/usr/bin/env bash
# `stewards_pbs_mep` overlay, login node (sourced as root after pbs_mep's login-pbsmep.sh; the entrypoint runs
# `set -euo pipefail`, so every step that may fail is guarded). The node program's venv (academy-py 1.0.0 with the
# node constraints, from PyPI ON THE LOGIN NODE) laid on the mapped account's facility home (shared /home), in the
# background with its own log: a facility block's lay-down task (hpc_bridge.stewards.lay_down_soon) then finds it ready
# — its `.ready` marker saying what it was built for, as node_install.venv_tag() does — and builds nothing on a compute
# node. node_install.install_cmd's shape (the same directory, constraints, venv and marker); idempotent. The constraints
# are this profile's node_constraints.txt: a link to src/hpc_bridge/node_constraints.txt, whose content profile.py
# copies into the merged profile.
set -u
MEPUSER=hpcbmep
d="/home/$MEPUSER/.hpc-bridge/counterpart"
c=/etc/hpcb/profile/node_constraints.txt
(
  # node_install.venv_tag(): the academy pin and the first 16 hex of the constraints' sha256
  h=$(sha256sum "$c" | cut -c1-16) || h=""
  tag="academy-py==1.0.0 $h"
  su - "$MEPUSER" -c "mkdir -p '$d' && chmod 700 '$d' && { [ \"\$(cat '$d/venv/.ready' 2>/dev/null)\" = '$tag' ] || \
    { rm -rf '$d/venv' && cp '$c' '$d/constraints.txt' && uv venv '$d/venv' --python '>=3.10' -q && \
    uv pip install -q --python '$d/venv/bin/python' -c '$d/constraints.txt' academy-py==1.0.0 && \
    printf '%s\n' '$tag' > '$d/venv/.ready'; }; }" >/var/log/hpcb-stewards-venv.log 2>&1 \
    || echo "[stewards_pbs_mep] WARNING: the node program's venv for $MEPUSER was not built (see the log)" \
       >>/var/log/hpcb-stewards-venv.log
) &
true
