// hpc-bridge's display mod (Layer 2 of making its tool calls readable): in Claude Code, a call to one of hpc-bridge's
// tools shows the answer's one-line summary instead of its raw structured answer. Display only: it draws, and reads
// what was drawn; it never changes, refuses or answers a call, calls a tool, or writes anything.
//
// - ToolResult (the result under a tool's row: VS Code's key/value table, the terminal's JSON): the summary, and
//   under it at most three short facts. ctrl+o, --verbose and an errored call show the engine's own view.
// - ToolUse on a phone, where the result sits behind a tap: the summary as one quiet line under the row.
// - ToolGroup (the terminal's folded "Called plugin:hpc-bridge:endpoint 3 times"): the latest call's summary and the
//   count, for a run of hpc-bridge calls alone.
// - The status line: the bound facility, the compute block while it is up or coming up, the session's spend.
//
// Where mods are off (an older Claude Code, a `-p` run that draws nothing) the plugin works as before: this module
// is one more entry in hooks.json, beside the credential guard. The vault's Modules/display-mod.md says more.

import type { Register } from 'claude-code'

import { HPC_TOOL, groupLine, nextBound, readAnswer, statusText, toolName } from './answer'
import type { Bound } from './answer'

export const register: Register = on => {
  let bound: Bound = {} // what the status line says; starts over on a reload, and the next answer fills it again

  on('ui.render', { component: 'ToolResult', props: { tool: HPC_TOOL } }, ($, e, next) => {
    const answer = e.props.isExpanded === true || e.props.isErrored ? undefined : readAnswer(e.props.output)
    if (answer === undefined) {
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

  on('ui.render', { component: 'ToolUse', props: { tool: HPC_TOOL } }, async ($, e, next) => {
    const p = e.props
    const isDone = !p.isRunning && !p.isErrored && !p.isInterrupted && p.isExpanded !== true
    const answer = e.surface === 'mobile' && isDone ? readAnswer(p.output) : undefined
    if (answer === undefined) {
      return next(e) // elsewhere the row's result is its ToolResult, drawn above
    }
    const { Box, Text } = $.ui.resolve(e)

    return (
      <Box flexDirection="column">
        {await next(e)}
        <Text dimColor>{answer.summary}</Text>
      </Box>
    )
  })

  on('ui.render', { component: 'ToolGroup', props: { calls: { tool: HPC_TOOL } } }, ($, e, next) => {
    const p = e.props
    const isOurs = p.isCallsOnly === true && p.calls.every(call => HPC_TOOL.test(call.tool))
    const line = isOurs && !p.isExpanded ? groupLine(p.calls) : undefined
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

  // The status line follows each successful answer. This hook only reads what the call answered: it hands the call
  // on unchanged and returns its result as it came, and if it fails, the call's own result stands (.catch).
  on('tool.call', { tool: HPC_TOOL }, async ($, e, next) => {
    const ran = await next(e)
    const answer = ran.deny === undefined && ran.isError !== true ? readAnswer(ran.result) : undefined
    if (answer !== undefined) {
      bound = nextBound(bound, toolName(e.tool), e, answer)
      if ((await $.session.surfaces()).length > 0) {
        $.ui.status(statusText(bound)) // nothing drawn in a plain -p run
      }
    }

    return ran
  }).catch(($, e, next) => next(e))
}
