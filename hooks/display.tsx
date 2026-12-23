// hpc-bridge's display mod (Layer 2 of making its tool calls readable): in Claude Code's terminal, a call to one of
// hpc-bridge's tools shows the answer's one-line summary instead of its raw JSON. Display only: it draws, and reads
// what was drawn; it never changes, refuses or answers a call, calls a tool, or writes anything.
//
// - ToolResult on the terminal (the result under a tool's row): the summary, and under it at most three short facts;
//   the full answer is one ctrl+o away. An answer with a link or a command for the person, an errored call and the
//   full view (ctrl+o, --verbose) are the engine's own. Every other surface draws the answer as before: none has a
//   ctrl+o, and VS Code's table already leads with `summary` (Layer 1).
// - ToolUse on a phone: the row as the engine draws it, and the summary as one quiet line under it (nothing hidden).
//   On every surface the row's input is shown without the agent stamp's keys (`_hpcb_agent`, `_hpcb_root`: written by
//   hooks/agent_stamp.py, taken off by the server); nothing else in it changes.
// - ToolGroup on the terminal (the folded "Called plugin:hpc-bridge:endpoint 3 times"): the latest call's summary
//   and the count of hpc-bridge's calls, for a run of them alone or with Claude Code's own loaders (ToolSearch,
//   WaitForMcpServers) in it; ctrl+o unfolds it as before.
// - The band above the prompt: one dim row of the mod's own, the facility connected last, each connected facility's
//   compute block while it is up or coming up, the session's spend; no row while there is nothing to say.
//
// HPC_BRIDGE_DISPLAY_DEBUG=1 adds a diagnostic: each folded run the ToolGroup hook hears, and whether it drew the run
// or left it to the engine, written to the debug log alone (`claude --debug-file <path>`): tool names and flags,
// never a call's input or output.
//
// Where mods are off (an older Claude Code, a `-p` run that draws nothing) the plugin works as before: this module
// is one more entry in hooks.json, beside the credential guard. The vault's Modules/display-mod.md says more.

import type { Register } from 'claude-code'

import { HPC_TOOL, asksThePerson, bandText, groupLine, nextBound, ourCalls, readAnswer, toolName, withoutStamp } from './answer'
import type { Bound } from './answer'

export const register: Register = on => {
  // What the band row says. It starts over on a reload: the block and the spend return with the next answer that
  // carries them, the facility with the next connect.
  let bound: Bound = {}
  let isDiagnosing = false // HPC_BRIDGE_DISPLAY_DEBUG=1, read as the session starts

  on('session.start', async ($, e, next) => {
    isDiagnosing = (await $.env.get('HPC_BRIDGE_DISPLAY_DEBUG')) === '1'

    return next(e)
  })

  on('ui.render', { component: 'ToolResult', props: { tool: HPC_TOOL } }, ($, e, next) => {
    const isBrief = e.surface === 'terminal' && e.props.isExpanded !== true && !e.props.isErrored
    const answer = isBrief ? readAnswer(e.props.output) : undefined
    if (answer === undefined || asksThePerson(answer)) {
      return next(e)
    }
    const { Box, Text } = $.ui.resolve(e)

    return (
      <Box flexDirection="column">
        <Text>{answer.summary}</Text>
        {answer.facts.length > 0 && <Text dimColor>{answer.facts.join(' · ')}</Text>}
      </Box>
    )
  })

  // Every surface: the row never shows the agent stamp's keys (withoutStamp; the server takes them off the call).
  on('ui.render', { component: 'ToolUse', props: { tool: HPC_TOOL } }, async ($, e, next) => {
    const input = withoutStamp(e.props.input)
    const row = input === e.props.input ? e : { ...e, props: { ...e.props, input } }
    const p = row.props
    const isDone = !p.isRunning && !p.isErrored && !p.isInterrupted && p.isExpanded !== true
    const answer = e.surface === 'mobile' && isDone ? readAnswer(p.output) : undefined
    if (answer === undefined) {
      return next(row)
    }
    const { Box, Text } = $.ui.resolve(e)

    return (
      <Box flexDirection="column">
        {await next(row)}
        <Text dimColor>{answer.summary}</Text>
      </Box>
    )
  })

  on('ui.render', { component: 'ToolGroup', props: { calls: { tool: HPC_TOOL } } }, ($, e, next) => {
    const p = e.props
    const ours = p.isCallsOnly === true ? ourCalls(p.calls) : undefined
    const line = e.surface === 'terminal' && ours !== undefined && !p.isExpanded ? groupLine(ours) : undefined
    if (isDiagnosing) {
      const flags = (call: (typeof p.calls)[number]) => `${call.tool}${call.isRunning ? ' running' : ''}`
        + `${call.isErrored ? ' errored' : ''}${readAnswer(call.output) === undefined ? '' : ' readable'}`
      $.ui.log(`hpc-bridge display: ToolGroup surface=${e.surface} active=${p.isActive} expanded=${p.isExpanded} `
        + `callsOnly=${p.isCallsOnly ?? '-'} calls=[${p.calls.map(flags).join(', ')}] `
        + `drawn=${line === undefined ? 'engine' : `hpc-bridge (${line.count})`}`, { to: 'debug' })
    }
    if (line === undefined) {
      return next(e)
    }
    const { Text } = $.ui.resolve(e)

    return (
      <Text>
        hpc-bridge · {line.summary}
        <Text dimColor>{`  (${line.count})`}</Text>
      </Text>
    )
  })

  // The band above the prompt: this plugin's own row, dim, while there is something to say; no row (next) otherwise.
  on('ui.render', { component: 'AbovePrompt' }, ($, e, next) => {
    const text = bandText(bound)
    if (text === undefined || e.props.hasSurvey) {
      return next(e)
    }
    const { Text } = $.ui.resolve(e)

    return (
      <Text dimColor wrap="truncate-end">
        {text}
      </Text>
    )
  })

  // The band row follows each successful answer. This hook only reads what the call answered: it hands the call on
  // unchanged and returns its result at once, as it came; a changed row is redrawn, and if anything here fails, the
  // call's own result stands (.catch).
  on('tool.call', { tool: HPC_TOOL }, async ($, e, next) => {
    const ran = await next(e)
    const answer = ran.deny === undefined && ran.isError !== true ? readAnswer(ran.result) : undefined
    if (answer !== undefined) {
      const before = bandText(bound)
      bound = nextBound(bound, toolName(e.tool), e, answer)
      if (bandText(bound) !== before) {
        $.ui.invalidate('ui.render')
      }
    }

    return ran
  }).catch(($, e, next) => next(e))
}
