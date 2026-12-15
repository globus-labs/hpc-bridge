// hpc-bridge's display mod (Layer 2 of making its tool calls readable): in Claude Code's terminal, a call to one of
// hpc-bridge's tools shows the answer's one-line summary instead of its raw JSON. Display only: it draws, and reads
// what was drawn; it never changes, refuses or answers a call, calls a tool, or writes anything.
//
// - ToolResult on the terminal (the result under a tool's row): the summary, and under it at most three short facts;
//   the full answer is one ctrl+o away. An answer with a link or a command for the person, an errored call and the
//   full view (ctrl+o, --verbose) are the engine's own. Every other surface draws the answer as before: none has a
//   ctrl+o, and VS Code's table already leads with `summary` (Layer 1).
// - ToolUse on a phone: the row as the engine draws it, and the summary as one quiet line under it (nothing hidden).
// - ToolGroup on the terminal (the folded "Called plugin:hpc-bridge:endpoint 3 times"): the latest call's summary
//   and the count, for a run of hpc-bridge calls alone; ctrl+o unfolds it as before.
// - The status line: the bound facility, the compute block while it is up or coming up, the session's spend.
//
// Where mods are off (an older Claude Code, a `-p` run that draws nothing) the plugin works as before: this module
// is one more entry in hooks.json, beside the credential guard. The vault's Modules/display-mod.md says more.

import type { Register } from 'claude-code'

import { HPC_TOOL, asksThePerson, groupLine, nextBound, readAnswer, statusText, toolName } from './answer'
import type { Bound } from './answer'

export const register: Register = on => {
  // What the status line says. It starts over on a reload: the block and the spend return with the next answer that
  // carries them, the facility with the next connect.
  let bound: Bound = {}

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

  on('ui.render', { component: 'ToolUse', props: { tool: HPC_TOOL } }, async ($, e, next) => {
    const p = e.props
    const isDone = !p.isRunning && !p.isErrored && !p.isInterrupted && p.isExpanded !== true
    const answer = e.surface === 'mobile' && isDone ? readAnswer(p.output) : undefined
    if (answer === undefined) {
      return next(e)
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
    const line = e.surface === 'terminal' && isOurs && !p.isExpanded ? groupLine(p.calls) : undefined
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
  // on unchanged and returns its result at once, as it came; the line is set after, without holding the call, and if
  // anything here fails, the call's own result stands (.catch).
  on('tool.call', { tool: HPC_TOOL }, async ($, e, next) => {
    const ran = await next(e)
    const answer = ran.deny === undefined && ran.isError !== true ? readAnswer(ran.result) : undefined
    if (answer !== undefined) {
      bound = nextBound(bound, toolName(e.tool), e, answer)
      void $.session.surfaces()
        .then(surfaces => {
          if (surfaces.length > 0) {
            $.ui.status(statusText(bound)) // the latest line, whichever call settles last; nothing in a plain -p run
          }
        })
        .catch(() => undefined)
    }

    return ran
  }).catch(($, e, next) => next(e))
}
