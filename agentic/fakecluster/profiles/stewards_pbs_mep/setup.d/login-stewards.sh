#!/usr/bin/env bash
# `stewards_pbs_mep` overlay, login node (sourced as root after pbs_mep's login-pbsmep.sh; the entrypoint runs
# `set -euo pipefail`, so every step that may fail is guarded). The node program's venv (academy-py with the node
# constraints, from PyPI ON THE LOGIN NODE) laid on the mapped account's facility home (shared /home), in the background
# with its own log: a facility block's lay-down task (hpc_bridge.stewards.lay_down_soon) then finds it ready — its
# `.ready` marker saying what it was built for, as node_install.venv_tag() does — and builds nothing on a compute node.
# It is laid as the product's install lays it (node_install.install_cmd): in the directory of this machine's
# architecture (`uname -m`), a build directory `venv-<the first 12 hex of the marker's sha256>` and the link `venv` to
# it. Idempotent. The constraints, and the academy pin in them, are the package's own: profile.toml's [repo_files] has
# profile.py copy src/hpc_bridge/node_constraints.txt into the merged profile.
set -u
MEPUSER=hpcbmep
d="/home/$MEPUSER/.hpc-bridge/counterpart"
c=/etc/hpcb/profile/node_constraints.txt
(
  # node_install.venv_tag(): the academy pin (node_install.ACADEMY, the constraints' own line) and the first 16 hex of
  # the constraints' sha256; node_install.venv_dir(): from the sha256 of that
  a=$(grep -m1 '^academy-py==' "$c" | cut -d' ' -f1) || a=""
  h=$(sha256sum "$c" | cut -c1-16) || h=""
  tag="$a $h"
  v="venv-$(printf %s "$tag" | sha256sum | cut -c1-12)"
  m="$d/$(uname -m)"
  su - "$MEPUSER" -c "mkdir -p '$m' && chmod 700 '$d' '$m' && { [ \"\$(cat '$m/venv/.ready' 2>/dev/null)\" = '$tag' ] || \
    { rm -rf '$m/$v' && uv venv '$m/$v' --python '>=3.10' -q && \
    uv pip install -q --python '$m/$v/bin/python' -c '$c' '$a' && \
    printf '%s\n' '$tag' > '$m/$v/.ready' && ln -sfn '$v' '$m/venv'; }; }" >/var/log/hpcb-stewards-venv.log 2>&1 \
    || echo "[stewards_pbs_mep] WARNING: the node program's venv for $MEPUSER was not built (see the log)" \
       >>/var/log/hpcb-stewards-venv.log
) &
true
