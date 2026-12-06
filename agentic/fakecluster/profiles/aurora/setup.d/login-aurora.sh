#!/usr/bin/env bash
# `aurora` overlay, login (after ensure_homes wrote each pool user's authorized_keys): each pool user gets a key of
# its own for ssh between compute nodes, as an Aurora user has, and its public half joins the user's authorized_keys
# on the shared /home. A swarm's job uses it to start a counterpart on each of its other nodes (mom-aurora.sh runs
# their sshd). Idempotent: the key is made once; its line is added once per boot (ensure_homes rewrites the file).
# The nodes' host keys are baked into the image, while known_hosts lives in the shared /home: after an image rebuild
# without --wipe, a remembered key for c1–c3 would be stale and `accept-new` would refuse the node. So each boot
# forgets them, and the first ssh to a node trusts its key once again.
for u in "${POOL_USERS[@]}"; do
  h="/home/$u"
  [ -d "$h/.ssh" ] || { mkdir -p "$h/.ssh" && chmod 700 "$h/.ssh"; }
  if [ ! -s "$h/.ssh/id_ed25519" ]; then
    ssh-keygen -q -t ed25519 -N "" -C "$u@aurora-nodes" -f "$h/.ssh/id_ed25519" </dev/null
  fi
  pub="$(cat "$h/.ssh/id_ed25519.pub")"
  grep -qxF "$pub" "$h/.ssh/authorized_keys" 2>/dev/null || printf '%s\n' "$pub" >> "$h/.ssh/authorized_keys"
  if [ -f "$h/.ssh/known_hosts" ]; then
    for n in c1 c2 c3; do ssh-keygen -q -R "$n" -f "$h/.ssh/known_hosts" >/dev/null 2>&1 || true; done
    rm -f "$h/.ssh/known_hosts.old"
  fi
  chmod 600 "$h/.ssh/authorized_keys" "$h/.ssh/id_ed25519"
  chown -R "$u:hpcb" "$h/.ssh"
done
echo "[aurora] each pool user has a key for ssh between compute nodes (c1–c3's host keys forgotten for this boot)"
