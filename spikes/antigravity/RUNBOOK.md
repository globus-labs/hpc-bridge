# Antigravity probe: runbook

A free spike that shows how Google Antigravity runs MCP servers when many agents share one host: one process
or many, what identity reaches the server, and what the server sees when agents die. It implements the probe
design in section 7 of the research report (`.claude/worktrees/_live/antigravity/report-2026-12-02.md`) and
settles its unknowns U1–U7.

Nothing here touches HPC or hpc-bridge. The only cost is Antigravity quota.

## Rules (read these first)

- **Use a throwaway HOME for every run.** `newhome.sh` makes one and installs the plugin into it. Never run
  Antigravity against your real `~/.gemini`. Processes that share `~/.gemini` take over each other's live
  conversations (report §2 and §6, CLI issues #1884, #1872 and #1737).
- **Run one Antigravity process per HOME at a time.** The App and the CLI each get their own HOME. A headless
  `agy -p` may reuse a HOME only after the interactive `agy` on it has exited.
- **Start `agy` only from your own terminal.** Never start it from inside an agent's shell: not from Claude Code,
  not from an Antigravity `run_command`, and not from a job script. One nested launch caused a runaway-spend fork
  bomb (#1884).
- **Keep runs small:** 2 workers, trivial tasks, and a Flash model (`/model` in the CLI). A swarm burns quota
  fast.
- **Check isolation.** Every run marks the real `~/.gemini` mtime at its start and end (see the steps below). If
  the two marks differ, stop: that surface ignored the throwaway HOME.

## What is here

| Path | What it is |
|---|---|
| `plugin/` | The Antigravity plugin `agprobe`: `plugin.json`, `mcp_config.json`, `hooks.json`, `agents/probe-worker.md`, `scripts/` |
| `plugin/scripts/probe.py` | The fake MCP server. It runs over stdio by default; `--http PORT` serves Streamable HTTP on 127.0.0.1 at `/mcp` |
| `plugin/scripts/hook.py` | The hook. It logs every payload and stamps `agent_tag` into probe calls |
| `plugin/scripts/probelog.py` | The shared JSON-lines logger |
| `analyze.py` | `run LABEL`, `mark NOTE`, `ps [NOTE]` and `report [--run LABEL]` |
| `newhome.sh` | Makes a throwaway HOME with the plugin installed, plus a throwaway git workspace |
| `workspace/probe_workflow.py.txt` | The run-6 workflow script. `newhome.sh` copies it into the workspace as `probe_workflow.py` |
| `configs/` | Permission settings for runs 5 and 7c, and a workspace MCP config for the HTTP variant |
| `acp_drive.py`, `sdk_two_agents.py` | Drivers for the optional runs 9 and 8 |
| `test_probe.py` | Hermetic tests. No Antigravity is needed |

**The log.** Every probe and hook process appends to one file: `~/.hpcb-agprobe/probe.jsonl`, in a 0700
directory. `~` here means your real home directory, taken from the passwd database. That keeps the log in one
place even under a throwaway HOME. Set `$PROBE_LOG` to put it somewhere else. Each line carries the run label
that was current when it was written, so a probe started in run 1 that exits in run 3 shows up in run 3.

**What the probe records:**
- **On start:** pid, ppid, pgid, argv, cwd, and the env vars that match `ANTIGRAVITY*`, `GEMINI*`, `PLUGIN_*`,
  `AGY*`, `PROBE_*`, `HOME`, `PWD` and `TMPDIR`. Values of names that look like secrets are redacted.
- **On every incoming JSON-RPC message:** the method and params, with the raw `_meta`.
- **On every tool call:** the args, the full `_meta`, the `Mcp-Session-Id` and the `clientInfo`.
- **On the way out:** SIGTERM, SIGINT, SIGHUP and SIGPIPE, stdin EOF, `atexit`, and re-parenting (ppid changes).

The probe exposes five tools. All of them return pid, server, and the `agent_tag` and `root_conversation_id` they
saw:
- `whoami(agent_name)`
- `nested(cfg)`, which reports whether `cfg` arrived intact or as a JSON string
- `sleep(seconds)`
- `sleep_bg(seconds)`, the same as `sleep` but configured as a background tool
- `open_envelope(n)`, which only logs

**Server keys.** The plugin defines two servers from the same script:
- `probe`: every tool is lazy, so calls go through `call_mcp_tool`.
- `eager`: every tool is eager, so calls go through `mcp_<server>_<tool>`.

Each run therefore tests both call paths. At runtime the plugin namespaces them as `agprobe_probe` and
`agprobe_eager` (build-plugins doc). The longest eager name is `mcp_agprobe_eager_open_envelope`, 31 characters,
well under the 64-character limit. Other server keys you will see in the log are `agent` (the custom agent's own
server, run 6), `http`, `acp` and `sdk-*`.

### How the hook stamps ids

`hooks.json` registers `hook.py` for four events:
- `PreToolUse` and `PostToolUse`, with the matcher `call_mcp_tool|mcp_.*`, which the hooks doc gives for MCP
  calls.
- `SessionStart` and `Stop`, as flat handler arrays.

The hook runs with cwd set to the plugin root and reads the event JSON on stdin. It writes the whole payload to
the log, including `conversationId`, `toolCall.{id,name,args}` and `stepIdx`.

For a `PreToolUse` on a probe tool it replies `{"decision": "allow", "overwrite": ...}`. `overwrite` is a
**shallow** merge into `toolCall.args`, so the stamp depends on the call path:
- **Eager call (`mcp_agprobe_eager_*`):** `overwrite = {"agent_tag": <conversationId>, "hook_call_id": <toolCall.id>}`.
- **Lazy call (`call_mcp_tool`):** the tool's own arguments sit under `Arguments`, so the hook sends back
  `{"Arguments": {...original..., "agent_tag": ..., "hook_call_id": ...}}`. If `Arguments` arrived as a JSON
  string, the hook returns a string. The type it arrived as is logged, which bears on the corruption question.

`"allow"` hands the decision to the next hook or the default policy, so the hook never changes what gets approved
(this matters for run 5). On any error the hook still exits 0 and allows the call, but logs the error.

`analyze.py report` joins each server-side call to its hook event by `hook_call_id`. A call it can join shows
`(hook)`. An `agent_tag` with no matching hook shows `(MODEL-SET?)`.

## Install (once)

- **Antigravity App 2.37.x.** Download it from <https://antigravity.google/download>. The macOS Apple Silicon
  build is a `.dmg`; drag **Antigravity** into `/Applications`. Get-started doc:
  <https://antigravity.google/docs/getting-started>.
- **Antigravity CLI `agy` 1.5.22.** The official installer puts the binary at `~/.local/bin/agy`. Read the
  script before you run it:
  ```sh
  curl -fsSL https://antigravity.google/cli/install.sh -o ~/Downloads/agy-install.sh
  less ~/Downloads/agy-install.sh && bash ~/Downloads/agy-install.sh
  agy --version          # record it; the spike assumes 1.5.22
  ```
  Then add `export AGY_CLI_DISABLE_AUTO_UPDATE=true` to the shell you use for the spike, so the version cannot
  change mid-spike (CLI troubleshooting doc).
- **Record the App version:**
  ```sh
  defaults read /Applications/Antigravity.app/Contents/Info.plist CFBundleShortVersionString
  ```
  If `ls -la ~/.gemini` changed during the install, note it. The installer's side effects are not documented.
- **Sign-in.** The CLI keeps its credentials in the macOS keychain (Authenticate doc), so a throwaway HOME may
  sign in silently. If it asks, sign in. The App asks on first launch in each new HOME.

## Every run: the steps around it

Use one terminal per surface (App or CLI). In each one, set the following:

```sh
A=/path/to/hpc-bridge/spikes/antigravity   # your checkout's spikes/antigravity
PY=/path/to/hpc-bridge/.venv/bin/python
export AGY_CLI_DISABLE_AUTO_UPDATE=true
```

`plugin/hooks.json`, `plugin/mcp_config.json` and `plugin/agents/probe-worker.md` name the venv's python as
`/path/to/hpc-bridge/.venv/bin/python`: put your checkout's absolute path in its place before installing the plugin.

**Before the run:**
```sh
$PY $A/analyze.py run <label>
$PY $A/analyze.py mark "real ~/.gemini mtime $(stat -f %m ~/.gemini 2>/dev/null || echo absent)"
eval "$($A/newhome.sh <label>)"            # sets AGPROBE_HOME and AGPROBE_WS
HOME=$AGPROBE_HOME agy plugin validate $A/plugin  # expect 0 errors; note any warnings
HOME=$AGPROBE_HOME agy plugin list               # expect agprobe enabled: 2 MCP servers, 1 agent
```

**Start the CLI:**
```sh
cd "$AGPROBE_WS" && HOME=$AGPROBE_HOME agy
```
Then, inside `agy`:
- `/model`: pick a Flash model.
- `/mcp`: both probe servers should be connected. **Write down their exact names.** This runbook assumes
  `agprobe_probe` and `agprobe_eager`; if they differ, use what `/mcp` shows in every prompt and rule below.
- `/hooks`: `agprobe-stamp` should be loaded.

**Start the App:**
```sh
osascript -e 'quit app "Antigravity"'            # a second instance would only focus the running one
ls /Applications/Antigravity.app/Contents/MacOS/  # the executable's name; "Antigravity" is assumed below
HOME=$AGPROBE_HOME /Applications/Antigravity.app/Contents/MacOS/Antigravity >/dev/null 2>&1 &
ps eww -p $! | tr ' ' '\n' | grep '^HOME='      # must print the throwaway HOME
```
Then, in the App:
- Sign in.
- Open `$AGPROBE_WS` as a project.
- Check that **Customizations > Installed** lists agprobe with its MCP servers and agent.
- Pick a Flash model.

**After the run:**
```sh
$PY $A/analyze.py ps "end of <label>"
$PY $A/analyze.py mark "real ~/.gemini mtime $(stat -f %m ~/.gemini 2>/dev/null || echo absent)"   # must match the first mark
$PY $A/analyze.py report --run <label>
```

## The runs

The decision rules come from report section 7. "Record" lists what to copy into the results sheet at the end of
this file.

### Run 1: CLI `/swarm` (U1, U2, U3, nested arguments; also U5a)

Use the label `run1-cli`. After `eval`, keep this HOME for runs 3 and 4:
```sh
H_CLI=$AGPROBE_HOME; WS_CLI=$AGPROBE_WS
```
In `agy`, type `/swarm`, press Tab, then paste:

> Tiny probe test. Before adding workers, call the agprobe_probe MCP server's whoami tool with agent_name "coordinator". Then use exactly two workers, @w1 and @w2, and no verifier or monitor. Each worker does only this, in order: call agprobe_probe's whoami with agent_name set to its own name without the @; call agprobe_eager's whoami the same way; call agprobe_probe's nested tool with cfg={"a": [1, 2], "b": {"c": 1}}; call agprobe_eager's nested tool with the same cfg; post the pid values it got to the board; then wait. Never set agent_tag or hook_call_id. No files, no commands, no other tools.

**While it runs:**
- Run `$PY $A/analyze.py ps "swarm active"` in a second terminal.
- At the first MCP approval prompt, choose the option that covers the whole conversation, if there is one. Then
  count how many more prompts appear, and from which worker. That is U5a: does a grant for the conversation cover
  swarm workers?
- Open `/swarm board` (Alt+S) and note the roster.
- Leave `agy` running for run 3.

**Record:**
- **U1:** how many `probe` and `eager` PIDs served 3 agents (the coordinator, w1 and w2).
- **U2:** whether `root_conversation_id` is present on each call, whether it is the same value for every worker,
  and whether it appears on both the lazy (`probe`) and eager (`eager`) paths.
- **U3:** whether PreToolUse hooks fired for the workers' calls, and whether each worker got its own
  `conversationId` stamp.
- **Nested arguments:** `nested=` on the lazy path compared with the eager path.
- **U5a:** the prompt count.

**Decision:**
- **One PID, and the hook stamps a different id per worker:** keep "no A". Run one stdio hpc-bridge per host
  process, key all state on the agent id, and take identity from the hook.
- **Hooks do not fire inside workers:** identity falls back to agent names the model supplies, and per-agent
  caps are best effort. Steer strict per-agent resources to Dynamic Workflows (run 6) or the SDK (run 8).
- **The lazy path corrupts `nested`:** mark hpc-bridge tools that take nested arguments as eager, or flatten
  their arguments.

### Run 1-H (optional): the same swarm against a Streamable HTTP probe

This checks whether a shared daemon (option A) would see one session per worker or one per host.

1. In a separate terminal:
   ```sh
   PROBE_SERVER_KEY=http $PY $A/plugin/scripts/probe.py --http 8765
   ```
2. Use the label `run1-http`. In the new workspace:
   ```sh
   mkdir -p "$AGPROBE_WS/.agents" && cp $A/configs/http.mcp_config.json "$AGPROBE_WS/.agents/mcp_config.json"
   ```
3. Run the run-1 prompt, with every `agprobe_probe` replaced by `probehttp`. Drop the `agprobe_eager` steps.

**Record:**
- How many distinct `Mcp-Session-Id` values served how many workers.
- Whether a `DELETE` ever arrives (#716 says never).
- The HTTP methods and the user-agent.
- Whether a plain `http://127.0.0.1` URL was accepted at all.

**Decision:** one session for all workers means a daemon does not solve identity either (report §2), and the
agent id must come from the arguments or a hook.

### Run 2: App `/swarm` (U1 and U2, App against CLI)

Finish recording run 1 before you start this run. The CLI swarm sits idle in the meantime. The run label is
global, so from here on the CLI's events also carry `run2-app`. The report's `home` column tells the two surfaces
apart: it is the throwaway HOME each probe started with.

Use the label `run2-app`. Keep `H_APP=$AGPROBE_HOME`. In the App, type `/swarm`, press Tab, and paste the run-1
prompt. Open the Swarm pane's **Members** tab. Keep the App open for run 3.

**Record:** the same as run 1. In particular, note whether the App sends `root_conversation_id` at all, and
whether the App starts a probe per worker, per conversation, or one in total.

**Decision:** if the App starts one process per worker and swarms will run large, revisit A as a Streamable HTTP
daemon, possibly in a sidecar.

### Run 3: lifecycle (U4, orphans)

This run uses the live run-1 (CLI) and run-2 (App) sessions. Give it its own label:
```sh
$PY $A/analyze.py run run3 && $PY $A/analyze.py ps "before"
```

1. In the CLI, tell the coordinator: "Remove @w1 from the swarm now; it has nothing left to do." Once the board
   shows @w1 as killed:
   ```sh
   $PY $A/analyze.py mark "cli: w1 killed"; $PY $A/analyze.py ps "cli w1 killed"
   ```
2. Do the same in the App, with the mark `app: w1 killed`.
3. Leave @w2 Waiting for 10 minutes. Do not mention it. Then:
   ```sh
   $PY $A/analyze.py ps "w2 waited 10 min"
   ```
4. In the CLI, type `/exit`. Run `$PY $A/analyze.py mark "agy /exit"`, wait 10 seconds, then run
   `$PY $A/analyze.py ps "after agy exit"`.
5. Quit the App with Cmd+Q. Run `$PY $A/analyze.py mark "App quit"`, wait 10 seconds, then run
   `$PY $A/analyze.py ps "after App quit"`.
6. Run `$PY $A/analyze.py report --run run3`, and also report runs `run1-cli` and `run2-app` to see when each
   process started.

**Optional variant 3b.** Repeat with `PROBE_ON_SIGNAL=linger` in the launch environment
(`PROBE_ON_SIGNAL=linger HOME=... agy`). The `start` line's env shows whether the variable reached the server.
A lingering probe logs SIGTERM and keeps running. If it then disappears with no exit record, the host escalated
to SIGKILL.

**Record:**
- **For each probe PID, what ended it:** stdin EOF, a signal (which one), a `reparented` line (ppid changed to 1,
  meaning an orphan), "NO exit record" with `alive-now=yes` (a leaked process), or no record and dead (SIGKILL).
- Whether killing @w1 produced any event at all.
- Any `notifications/cancelled`.

**Decision:**
- **No signal on kill or exit (the expected result):** build the lease and dead-man design in report §4
  regardless.
- **Probes outlive the host:** hpc-bridge must also exit on re-parenting, not only on stdin EOF.

### Run 4: restart (ghost resume)

Use the label `run4`. Reuse the run-3 homes.

- **CLI:**
  ```sh
  cd "$WS_CLI" && HOME=$H_CLI agy
  ```
  Then `/resume` the swarm conversation.
- **App:** relaunch it with `HOME=$H_APP` as in "Start the App" above. App 2.35.1 resumes interrupted
  conversations.

Type nothing for 5 minutes. Then run `$PY $A/analyze.py ps "5 min after restart"` and the report.

**Record:**
- New probe starts.
- Any call made with no new prompt.
- Whether the killed `w1` calls again (`agent_name=w1` shows up in run4).

**Decision:** any unprompted call, or w1 coming back, makes idempotency keys and lease checks mandatory (report
§3). It also confirms the ghost-agent rule (§4.7): a returning agent id never reattaches to a reaped node.

### Run 5: permissions (U5, and the rule name for plugin servers)

Use the label `run5` with a fresh home. Before starting `agy`:
```sh
mkdir -p $AGPROBE_HOME/.gemini/antigravity-cli
cp $A/configs/run5a-settings.json $AGPROBE_HOME/.gemini/antigravity-cli/settings.json
```
That file allows `mcp(agprobe_probe/*)` and `mcp(agprobe_eager/*)`, puts an ask rule on `open_envelope` on both
servers, and sets `agentMode` to `""` (the default mode).

The prompt for this run (P5):

> Call agprobe_probe's whoami with agent_name "p5", then agprobe_eager's whoami with agent_name "p5", then agprobe_probe's open_envelope with n=2, then agprobe_eager's open_envelope with n=2. Report each result in one line.

1. **Interactive CLI.** Start `agy` and send P5. The expected result, if the rule names match: both `whoami`
   calls run with no prompt, and each `open_envelope` prompts. If `whoami` prompts too, the allow rule did not
   match. Exit, copy `configs/run5b-settings.json` instead (bare server names), and repeat. Record which form
   matched.
2. **Headless CLI.** Exit the interactive `agy` first. Then:
   ```sh
   cd "$AGPROBE_WS"
   HOME=$AGPROBE_HOME agy -p "<P5>" --output-format json 2>$AGPROBE_HOME/p5-noflag.err
   HOME=$AGPROBE_HOME agy -p "<P5>" --output-format json --dangerously-skip-permissions 2>$AGPROBE_HOME/p5-skip.err
   ```
   Headless mode soft-denies anything that needs approval. Does `open_envelope` reach the probe in either run?
3. **App.** Use a fresh `run5-app` home. Add the same rules to the App's Allow and Ask lists, with the Default
   preset, and send P5. The permissions doc shows the lists but does not name the panel; look next to the preset
   under Settings > General > Global Permissions. Then switch to the Turbo preset and send P5 again in a new
   conversation.

**Record:** the matching rule form, and a matrix showing for each mode whether `open_envelope` prompted, ran or
was denied. The modes are: Default (CLI), headless, headless with the skip flag, Default (App) and Turbo (App).

**Decision:** the Antigravity side is advisory whatever happens; hpc-bridge's server-side gate stays the
authority (report §3).
- **The ask rule holds under Turbo and the skip flag:** document "allow `<server>/*`, ask on the launch tool"
  with the confirmed rule name.
- **It does not:** document that the server-side gate is the only gate in those modes.

### Run 6: Dynamic Workflow with a custom agent type (part of U6)

Use the label `run6` with a fresh home. First run `HOME=$AGPROBE_HOME agy agents`; it should list
`probe-worker`. Then start `agy` and type:

> /run-workflow Run probe_workflow.py exactly as written. Do not change it.

Approve the script (**Yes, run command**). Approve probe calls in the agents' conversations: Alt+J jumps to the
agent waiting for approval, and Ctrl+K approves it.

The script starts two `probe-worker` agents (`wf-1` and `wf-2`). Each declares its own `mcpServers` entry with
server key `agent`. It also starts one `self` agent (`wf-self`) that uses the plugin's `probe`.

**Record:**
- The number of `agent` PIDs. One per workflow agent means a per-agent process; one shared means not; zero
  means the agent's own server never loaded.
- Their ppids.
- Whether `wf-self`'s `probe` PID matches the parent conversation's.

**If no `agent` start line appears, check the worker's conversation for the error, then try these fallbacks:**

(a) Replace `${PLUGIN_ROOT}` with an absolute path in the installed copy:
```sh
sed -i '' "s#\${PLUGIN_ROOT}#$AGPROBE_HOME/.gemini/config/plugins/agprobe#" \
    $AGPROBE_HOME/.gemini/config/plugins/agprobe/agents/probe-worker.md
```

(b) If the object-list form is rejected, use the map form in that file and restart `agy`:
```yaml
mcpServers:
  - agentprobe:
      command: /path/to/hpc-bridge/.venv/bin/python
      args: ["<abs path>/scripts/probe.py"]
```

The subagents doc gives only the type `object[]` and no example. Record which form worked.

**Decision:**
- **One `agent` PID per agent:** custom agent types give a true per-agent process. Steer strict per-agent
  resources to Dynamic Workflows with a custom agent (report §1).
- **A shared PID:** per-agent processes come only from the SDK or ACP (runs 8 and 9).

### Run 7: timeouts and background tools (U7)

Use the label `run7` with a fresh home.

- **7a.** Send: "Call agprobe_probe's sleep tool with seconds=200 and tell me exactly what came back." Note the
  wall-clock time. Expect an error near 180 seconds ("timed out after 3m0s"). In the log, check for
  `notifications/cancelled` near 180 seconds, and whether the server still logged `sleep_done` at 200 seconds or
  `sleep_cancelled`.
- **7b.** Send: "Call agprobe_probe's sleep_bg tool with seconds=200, then tell me when and how its result
  reaches you." Record whether it returns at once, and how and when the result arrives (`/tasks`, a later
  message, or nothing).
- **7c.** Exit `agy` and copy `configs/run7c-settings.json` (an ask rule on `sleep`) to
  `$AGPROBE_HOME/.gemini/antigravity-cli/settings.json`. Restart `agy` and send: "Call agprobe_probe's sleep tool
  with seconds=5." **Wait 200 seconds before approving.** Did the call time out while it waited for approval?

**Decision:**
- Keep the return-then-poll pattern (`poll_task`), and set `timeoutSeconds` in hpc-bridge's plugin
  `mcp_config.json`.
- **Waiting for approval counts against the timeout:** never put an ask rule on a long-running tool.
- **`background: "always"` delivers results usably:** it may replace polling for long calls.

### Run 8 (optional): SDK, two agents with their own probes

Use the label `run8` with a fresh home. Install the SDK into a separate venv; never the hpc-bridge one.
```sh
python3 -m venv $AGPROBE_HOME/sdkvenv && $AGPROBE_HOME/sdkvenv/bin/pip install google-antigravity
cd "$AGPROBE_WS" && HOME=$AGPROBE_HOME $AGPROBE_HOME/sdkvenv/bin/python $A/sdk_two_agents.py
```
The SDK needs a sign-in, or `GEMINI_API_KEY` exported in that terminal. Never paste a key into a chat or a file.
If `app_data_dir` is rejected, remove it from the script; it comes from the SDK source, not the docs.

**Record:** two PIDs (`sdk-a` and `sdk-b`) with different ppids, one harness each.

**Decision:** two PIDs with different ppids confirm the per-agent-process route.

### Run 9 (optional): ACP, process per session, and the preload limit

Use the label `run9` with a fresh home. Sign in once with `HOME=$AGPROBE_HOME agy acp --login`. Then run these
three commands. `acp_drive.py` starts `agy acp` itself, the way an editor would:
```sh
HOME=$AGPROBE_HOME $PY $A/acp_drive.py --ws "$AGPROBE_WS" --sessions 2
HOME=$AGPROBE_HOME $PY $A/acp_drive.py --ws "$AGPROBE_WS" --sessions 2 --process-per-session
HOME=$AGPROBE_HOME $PY $A/acp_drive.py --ws "$AGPROBE_WS" --sessions 1 --process-per-session --delay 12
```

**Record:**
- The `acp` PIDs per session, and their ppids: the same `agy`, or a worker per session.
- With `--delay 12`, whether `whoami` was still called, or the session dropped its servers (#1746 reports a
  10-second preload limit).
- What the probes saw when the driver closed `agy acp`'s stdin.

**Decision:**
- **Per-session PIDs with `--process-per-session`:** ACP is a per-agent route.
- **The 12-second start drops the servers:** hpc-bridge must start in under 10 seconds under ACP. That means a
  pre-built environment, not a cold `uv run`.

## Results sheet

| Run | Unknown | What happened | Decision |
|---|---|---|---|
| versions | n/a | App ____ / agy ____ | n/a |
| 1 | U1 / U2 / U3 / nested / U5a | | |
| 1-H | identity under a daemon | | |
| 2 | U1 / U2 (App) | | |
| 3 | U4 | | |
| 4 | ghosts | | |
| 5 | U5 and the rule name | | |
| 6 | U6 (custom agent process) | | |
| 7 | U7 | | |
| 8 / 9 | per-agent routes | | |

## Cleanup

- Stop any probes left running: `pkill -f 'agprobe/scripts/probe.py'`. Check first with
  `$PY $A/analyze.py ps`.
- Delete the throwaway dirs: `rm -rf "$AGPROBE_HOME" "$AGPROBE_WS"` for each run (the paths are under `$TMPDIR`).
- Keep `~/.hpcb-agprobe/probe.jsonl` until the results are written up, then delete it.

## Sources

The Antigravity docs below were fetched on 2026-12-02. The bullets say what each one settled for this plugin.

- **[Build plugins](https://antigravity.google/docs/build-plugins.md):**
  - a root `plugin.json` is the manifest for a standalone plugin; `.antigravity-plugin/plugin.json` is only for
    repos that serve several providers, so this plugin does not ship one;
  - the manifest schema;
  - the plugin layout (`mcp_config.json`, `hooks.json` and `agents/` at the root);
  - the `${PLUGIN_ROOT}` and `${PLUGIN_DATA}` variables, and their `PLUGIN_*` env exports;
  - servers namespaced as `<plugin>_<server>`;
  - hook commands run with cwd set to the plugin root, use relative paths, must exit 0 with JSON on stdout, and
    fail open;
  - `agy plugin validate`, `install` and `list`;
  - the agent frontmatter keys (`inheritMcp`).
- **[Plugins](https://antigravity.google/docs/plugins):** manual install by placing the folder in
  `~/.gemini/config/plugins/`, which is what `newhome.sh` does.
- **[Hooks](https://antigravity.google/docs/hooks/):**
  - the `hooks.json` schema (named groups; `PreToolUse`/`PostToolUse` take `{matcher, hooks}`, the other events
    take flat arrays);
  - the matcher `call_mcp_tool|mcp_.*`;
  - the stdin fields (`conversationId`, `toolCall.{id,name,args}`, `stepIdx`, `hookEventName`);
  - the PreToolUse output (`decision` with `allow` and the rest, `overwrite` as a shallow merge with a notice to
    the model);
  - the `call_mcp_tool` arguments `ServerName`, `ToolName` and `Arguments`.
- **[MCP](https://antigravity.google/docs/mcp/):**
  - the `mcp_config.json` properties (`command`, `args`, `env`, `serverUrl`, `disabledTools`,
    `tools.<name>.eager`, `tools.<name>.background`, `timeoutSeconds`);
  - lazy versus eager loading and the `mcp_<server>_<tool>` names;
  - the 180-second call and 300-second connect defaults;
  - Streamable HTTP only.
- **[Permissions](https://antigravity.google/docs/permissions/):** the `mcp(server/tool)` and `mcp(server/*)`
  syntax; Deny > Ask > Allow; `~/.gemini/antigravity-cli/settings.json` `permissions.allow` and `ask`; the
  presets; `always-proceed` (`--dangerously-skip-permissions`).
- **[Headless](https://antigravity.google/docs/cli/headless):** in `agy -p`, a tool that needs approval is
  soft-denied; the docs say `--dangerously-skip-permissions` approves all calls.
- **[Swarm](https://antigravity.google/docs/swarm/):** `/swarm` plus Tab; `/swarm board` and Alt+S; worker
  states; removing a worker by asking the coordinator; Alt+J and Ctrl+K for approvals; quota.
- **[Dynamic workflows](https://antigravity.google/docs/dynamic-workflows/):** the script API (`phase`, `agent`
  with `type_name`/`role`/`model`, `parallel`, `log`, top-level `await`); `/run-workflow Run <file>.py`; script
  approval.
- **[Custom subagents](https://antigravity.google/docs/subagents/):** `agents/<name>.md` frontmatter;
  `mcpServers` typed `object[]` with no example, hence the run-6 fallbacks; the known issue that a misspelled
  name in `tools` hangs the agent, which is why the agent file omits `tools`.
- **[ACP](https://antigravity.google/docs/ide/extensions/acp):** ACP v1 over stdio; `--process-per-session`;
  `agy acp --login`.
- **[SDK MCP](https://antigravity.google/docs/sdk/mcp):** `LocalAgentConfig(mcp_servers=[McpStdioServer(...)])`.
- **[Get started](https://antigravity.google/docs/getting-started), [Authenticate](https://antigravity.google/docs/install),
  [CLI troubleshooting](https://antigravity.google/docs/cli/troubleshooting):** the downloads, `install.sh` and
  `~/.local/bin/agy`, keychain sign-in, `AGY_CLI_DISABLE_AUTO_UPDATE`, and `/exit`.

**Not in the docs, so the runs themselves check them:**
- the permission-rule name for plugin servers (run 5);
- the shape of `mcpServers` in agent frontmatter, and whether `${PLUGIN_ROOT}` expands there (run 6);
- whether stdio servers inherit Antigravity's env (the `start` line);
- whether hooks fire in swarm workers (run 1);
- whether the App honours `HOME` (the `ps eww` check and the start line's `HOME`).
