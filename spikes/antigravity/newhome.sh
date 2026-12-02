#!/bin/sh
# Make a throwaway HOME with the agprobe plugin installed, and a throwaway git workspace. Never touches ~/.gemini.
#   eval "$(/path/to/spikes/antigravity/newhome.sh run1-cli)"   -> sets AGPROBE_HOME and AGPROBE_WS
# The plugin is installed by copying it into $HOME/.gemini/config/plugins/ ("Manual plugin installation",
# https://antigravity.google/docs/plugins). The copy stays writable, for the run-6 fallbacks in RUNBOOK.md.
set -eu
here=$(cd "$(dirname "$0")" && pwd)
label=${1:-run}
h=$(mktemp -d -t "agprobe-home-$label")
ws=$(mktemp -d -t "agprobe-ws-$label")
mkdir -p "$h/.gemini/config/plugins"
cp -R "$here/plugin" "$h/.gemini/config/plugins/agprobe"
cp "$here/workspace/probe_workflow.py.txt" "$ws/probe_workflow.py"
printf 'Throwaway workspace for the agprobe spike (%s).\n' "$label" > "$ws/README.txt"
git -C "$ws" init -q
git -C "$ws" add -A
git -C "$ws" -c user.name=agprobe -c user.email=agprobe@localhost -c commit.gpgsign=false \
  commit -q --no-verify -m "agprobe workspace"
echo "export AGPROBE_HOME='$h' AGPROBE_WS='$ws'"
