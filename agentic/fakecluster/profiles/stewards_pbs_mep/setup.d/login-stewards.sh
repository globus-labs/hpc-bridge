#!/usr/bin/env bash
# `stewards_pbs_mep` overlay, login node (sourced as root after pbs_mep's login-pbsmep.sh; the entrypoint runs
# `set -euo pipefail`, so every step that may fail is guarded). The node program's venv (academy-py 1.0.0, from PyPI ON
# THE LOGIN NODE) laid on the mapped account's facility home (shared /home), in the background with its own log: a
# facility block's lay-down task (hpc_bridge.stewards.lay_down_soon) then finds `.ready` there and builds nothing on a
# compute node. node_install.install_cmd's shape (the same directory, venv and marker); idempotent.
set -u
MEPUSER=hpcbmep
d="/home/$MEPUSER/.hpc-bridge/counterpart"
(
  su - "$MEPUSER" -c "mkdir -p '$d' && chmod 700 '$d' && { [ -f '$d/venv/.ready' ] || { rm -rf '$d/venv' && \
    uv venv '$d/venv' --python '>=3.10' -q && uv pip install -q --python '$d/venv/bin/python' academy-py==1.0.0 && \
    touch '$d/venv/.ready'; }; }" >/var/log/hpcb-stewards-venv.log 2>&1 \
    || echo "[stewards_pbs_mep] WARNING: the node program's venv for $MEPUSER was not built (see the log)" \
       >>/var/log/hpcb-stewards-venv.log
) &
true
