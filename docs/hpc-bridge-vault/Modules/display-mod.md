# display-mod

> [!abstract] Role
> Layer 2 of readable tool calls: a Claude Code **mod** (a hooks module, `hooks/display.tsx`) shipped in the plugin. In the terminal it draws each hpc-bridge call's result as the answer's `summary` ([[display]], Layer 1) instead of its raw JSON, and folds a run of calls into that line; on every surface it keeps the bound facility, the compute block and the session's spend on the status line. Display only, and only in Claude Code: the MCP server is untouched, and every other host is unaffected.

## Why
Layer 1 made the line part of the answer (`summary`, its first field), for any host, and Claude Code's VS Code extension already shows it first in its table of the answer's fields. The terminal still showed a call's result as its JSON and folded consecutive calls into "Called plugin:hpc-bridge:endpoint 3 times". There a mod draws those sites itself, so the person reads `polaris · compute block up on debug · job 1.pbsserver · session 0.42 NH` where the JSON or the count was, and the whole answer is one ctrl+o away.

## What it does
`hooks/hooks.json` names the module under `modules`, beside the credential guard's PreToolUse command hook (both register; `claude plugin validate .` lists them). `register` (in `display.tsx`) adds four hooks, each for hpc-bridge's tools alone; the reading is in `hooks/answer.ts`, plain functions.

| Site | What the person sees | When the engine's own drawing stands |
|---|---|---|
| `ToolResult` on the terminal (the result under a call's row) | the `summary`, and under it, dim, at most three facts (`complete · block warm`) | VS Code, the desktop app and a phone (none has a ctrl+o, so a brief view would hide a command's output, a link, a command for the person); the full view (`isExpanded`: ctrl+o, `--verbose`); an errored call; an answer that gives the person a link or a command to run (`login_url`, `preauth_command`, `confirm_command`: `asksThePerson`); an answer with no summary |
| `ToolUse` on a phone (the row) | the engine's row, whole, then the summary as one quiet line under it: nothing hidden, the result still a tap away | every other surface, and a call that runs, errored or was cut |
| `ToolGroup` on the terminal (the folded run) | `hpc-bridge · <the latest finished call's summary>  (3 calls)`, `(4 calls · 1 running)` while one runs; ctrl+o unfolds it as before | every other surface; a group with any other tool, or more than calls (`isCallsOnly` not true: an error, a hook's row); an unfolded group; a run with no answer yet |
| status line (`$.ui.status`, after each successful answer) | `hpc-bridge · polaris · compute block warm · session 0.42 NH` | cleared while nothing is known; never set where nothing draws (`$.session.surfaces()` empty: a plain `-p` run) |

- **Which tools.** `HPC_TOOL`: `mcp__plugin_hpc-bridge_endpoint__<tool>`, the name Claude Code gives a plugin's MCP tool (`plugin_<plugin>_<server>`: the plugin's `name`, the `.mcp.json` key `endpoint`) — the same installed from the marketplace or loaded with `--plugin-dir`, as the credential guard's own test pins ([[Plugin packaging]]). A bare server's tools (`mcp__endpoint__…`, the agentic harness's registration) and any other plugin's are never matched.
- **Reading an answer.** `readAnswer` takes a call's stored output, typed `unknown`: Claude Code stores an MCP answer as its `structuredContent`'s JSON, a string (read off real transcripts, 2.1.335–2.1.341); an MCP result object (`structuredContent`, else its `content`) and a content-block array (the first text block holding a JSON object) are read too. `list_facilities`' structured answer (`{"result": [...]}`, no `summary`) gets the server's words, `2 facilities: anvil, polaris` (registry ids only); its content blocks lead with that headline. Anything else — no JSON, no summary, a throw — draws the engine's own row.
- **Facts.** `factsOf` walks the answer's fields in order (the order Layer 1 gave them, [[display]] "Which fields lead") and keeps a field only from its list (`status`, `phase`, `reason`, `kind`, `block_state`, `exit_code`, `session_spend`, `reused`, `tasks`, `in_flight`, `mode`, an id in `handle`/`job`/`campaign`/`swarm`), only when its value has the shape the server gives it (a literal, an integer, a figure, one of hpc-bridge's own ids), never one the summary already says (whole words; a summary that names the session's spend keeps its own figure alone), three at most. A spend figure is written exactly as the server writes one (`display._num`: from the double's exact value, a tie to even — `fixed`), on the status line too.
- **The status line's facts.** `nextBound` keeps three things between answers:
  - the bound facility, from a `connect_facility` that bound one (`needs_account`, `provisioning`: the summary's first part, a slug, which Layer 1 sets only to the session's key — the answer's `facility` field echoes what the call typed and is never read). A connect to another facility drops the block, which was the old facility's;
  - the compute block while it is `warm` or `provisioning`, from every answer that says its state (`ensure_endpoint_up`, `stop_endpoint`, `teardown_endpoint`, `run_shell`, `poll_task`, `reset_session`) on the compute shape — a call whose `shape` is `login`, or a poll of a `login-N` task, is the login node's and leaves it; `cold` drops it;
  - the session's spend above 0 (the session's own total, across facilities: a rebind keeps it); a `null` figure (not known) leaves the last one.

  They live in the module, so a reload starts them over: the block and the spend return with the next answer that carries them, the facility only at the next connect (a facility pinned at the server's start, with no connect, is never shown). The line is set after the call has returned, from the latest state, so it never holds the model's answer.

> [!warning] Display only
> No hook changes, refuses or answers a call: the `tool.call` hook hands the call on unchanged and returns its result at once, as it came (the status line is set after, without holding the call), and has a `.catch` that replays that result if anything after it throws (validate lists it as a gating hook *with* `.catch`). No `$.mcp.call`, no network, no file written, nothing that starts or confirms spend. Its test checks the result comes back exactly as the engine answered, while `session.surfaces` is still unanswered.

> [!warning] Never agent text, and never hide what the person needs
> Everything drawn is the server's `summary` (built safe by [[display]]: never a command, its output, a path, a URL, a secret or a typed facility) or a fact from the list above, in a shape the server gives it. A command's output (`stdout`), a typed `facility` and the notice are never read; a free-text value where a literal goes is dropped. All of it is plain `Text`. A brief view replaces a result only where the whole answer is one key away (the terminal's ctrl+o), and never one that hands the person a link or a command.

## Where mods are off
- **An older Claude Code** reads hooks.json as before: the guard's `hooks` register, and the key it does not know is passed over (today's runtime ignores an unknown key in hooks.json without a word, as validate shows; one from before hooks modules never read `modules`). No `engines["claude-code"]` range is declared: a copy outside its range is off *whole* (the server, the skill and the guard too), which would be worse than drawing the engine's own rows.
- **`claude -p`, the Agent SDK:** nothing draws, so no `ui.render` site is raised and the status line is never set; the `tool.call` hook only reads. The agentic harness registers the server directly, not as a plugin, so the mod is not loaded there at all.
- **Other hosts** (Codex, Hermes, Claude Desktop's MCP, VS Code's own MCP): they never load a Claude Code plugin's hooks; they get Layer 1 — the same line as the answer's first field.

## Tests
`claude plugin test .` runs `hooks/display.test.tsx` (the kit `claude-code/testing`) on answers recorded from the real server (`hooks/display.fixtures.ts`): the result card and the group line on the terminal, and the engine's view on VS Code, the desktop app and a phone; the phone's quiet line; the three output shapes; the facts' rules; each pass-through; spend figures against the server's own; and the status line over runs of calls (a facility switch, login-shape answers, a cold block, the call answered before the line is set). `scripts/display_mod_fixtures.py` records those answers: each call goes through the server's headline hook and FastMCP's conversion, its tool body a stand-in, with polaris (or anvil) bound.

> [!warning] The mod's own tests run locally only
> CI has no Claude Code, so it never runs `claude plugin test` or the type-check: run both before a change to `hooks/` lands. What CI does run, the unit tier's `tests/test_display_mod.py`, checks that hooks.json names the module beside the guard, that `HPC_TOOL` meets every tool's name and no other server's, and that the recorded answers are what the server answers today (re-record, then re-run the mod's tests). It guards the answers' shapes and summaries, not the mod's logic.

Type-check (TypeScript 5.4 or newer) against the engine's declarations, `claude-code.d.ts`, which the engine writes for the build that runs (the plugin-authoring skill names its path): the `tsconfig.json` in that file's header, kept outside the plugin, its `include` naming that file and `hooks/`.

## See also
[[display]] · [[server]] · [[Plugin packaging]] · [[The MCP tools]] · [[Cross-harness portability]]
