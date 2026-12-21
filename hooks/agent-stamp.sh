#!/bin/sh
# hpc-bridge's agent stamp: runs agent_stamp.py (beside this file; it says which agent makes an hpc-bridge tool call)
# with the plugin's own Python — the venv uv made for the server (bin/ on POSIX, Scripts/ on Windows) — else with a
# Python uv finds (bin/run-with-uv, as .mcp.json starts the server). The first argument names the harness's adapter
# (default claude-code). Whatever goes wrong, this writes nothing and exits 0: the call goes on unstamped, as the one
# implicit agent, never blocked.
here=$(CDPATH='' cd -- "$(dirname -- "$0")" 2>/dev/null && pwd) || exit 0
root=$(dirname -- "$here")
for py in "$root/.venv/bin/python" "$root/.venv/Scripts/python.exe"; do
  if [ -x "$py" ]; then
    "$py" -I "$here/agent_stamp.py" "$@" 2>/dev/null
    exit 0
  fi
done
"$root/bin/run-with-uv" run --no-project --quiet python -I "$here/agent_stamp.py" "$@" 2>/dev/null
exit 0
