# Probe spike results

## Runs 1 and 1b (2026-12-02)

**Setup:**
- Antigravity CLI `agy` 1.5.22, headless (`agy -p "/swarm …" --output-format stream-json`).
- Model `gemini-4-hydrogen-low`.
- `--sandbox`.
- Session-only settings allowing only `mcp(agprobe_probe/*)` and `mcp(agprobe_eager/*)`. Headless mode soft-denies every other tool.
- A throwaway HOME from `newhome.sh`, signed in once by the user. The user's real `~/.gemini` was unchanged (mtime checked before and after).
- The raw stream-json and the probe log were kept outside the repo.

**Run 1, a standard `/swarm` (the coordinator added `@w1` and `@w2` clean):**
- The coordinator's `whoami` call reached the probe, with the hook's stamp and `_meta`.
- **Both workers reported that the probe's tools were not available.** One wrote "no MCP tools declared". Only the coordinator had `call_mcp_tool`.

**Run 1b, the same task, but the coordinator was told to fork each worker from its own conversation.** The workers called both servers, and the analysis (`analyze.py report --run run1b-cli`) shows:

| Unknown | Result |
|---|---|
| **U1**: process model | **One** `probe` process and **one** `eager` process served the coordinator and both workers. The process is shared |
| **U2**: `root_conversation_id` | The same value on every call, on both the lazy and eager paths. It is the swarm's id |
| **Per-worker id** | **`_meta["antigravity.google/conversation_id"]` is per worker**: the coordinator `c21322e0…`, w1 `538efe3a…`, w2 `9a60f12d…`. It equals the hook's `conversationId` on all 9 calls |
| **U3**: hook inside workers | The PreToolUse hook fired inside the forked workers, each with its own id |
| Nested arguments | Exact on both the lazy (`call_mcp_tool`) and eager paths |
| Plugin permission rule | `mcp(<plugin>_<server>/*)` (here `agprobe_probe`) allowed the tools headless |
| **U4** (part): host exit | Each server got stdin EOF when `agy` exited, and no signal |

**What it decides for hpc-bridge** (vault `Planned/Agent swarms.md`, §2 and §5):
- Agent identity comes from the request's `_meta.conversation_id`, and the swarm from `root_conversation_id`. No hook is needed.
- One hpc-bridge process serves the whole swarm, so all per-agent state is keyed on that id.
- Workers that use hpc-bridge must be forked from the coordinator.

**Still open:**
- The App runs (2 and 4): process model and `_meta` in the App, and ghost resume.
- Killed and Waiting workers (run 3, interactive).
- Ask rules (run 5).
- Custom agent types for workers (run 6).
- Timeouts and `background` (run 7).
- The SDK and ACP routes (runs 8 and 9).
