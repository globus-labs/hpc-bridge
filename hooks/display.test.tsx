// The display mod (display.tsx) on recorded hpc-bridge answers (display.fixtures.ts), on every surface.
// Run: claude plugin test .   (from the repository root, which is the plugin's folder; Claude Code only, not in CI)
import { describe, expect, test } from 'claude-code/testing'
import type { Engine } from 'claude-code/testing'
import type { On } from 'claude-code'

import { spend } from './answer'
import { ANSWERS } from './display.fixtures'

const PLUGIN = 'hpc-bridge'
const OTHERS = ['vscode', 'desktop', 'mobile'] as const // no ctrl+o there: the answer is drawn as the engine draws it
const ALL = ['terminal', ...OTHERS] as const
type Surface = (typeof ALL)[number]
type Name = keyof typeof ANSWERS

// The kit's runtime has timers; the API's declarations (no DOM, no Node) do not name them.
declare function setTimeout(callback: () => void, ms: number): unknown

/** What Claude Code stores as an MCP call's output (ToolUse/ToolResult `output`): its structured content's JSON. */
function stored(name: Name): string {
  const result = ANSWERS[name].result
  return 'structuredContent' in result
    ? JSON.stringify(result.structuredContent)
    : result.content.map(block => block.text).join('\n')
}

/** The recorded answer with some fields changed, stored as Claude Code stores it. */
function changed(name: Name, fields: Record<string, unknown>): string {
  return JSON.stringify({ ...JSON.parse(stored(name)), ...fields })
}

function summaryOf(name: Name): string {
  const result = ANSWERS[name].result
  return 'structuredContent' in result && 'summary' in result.structuredContent
    ? result.structuredContent.summary
    : result.content[0].text
}

/** A hook beneath the plugin that stands for the engine's own drawing, so a pass-through shows as `engine`. */
function engineDraws(on: On) {
  on('ui.render', ($, e) => {
    const { Text } = $.ui.resolve(e)

    return <Text>engine</Text>
  })
}

async function texts(ui: { findAll: (q: { type: string }) => Promise<{ text: string }[]> }): Promise<string[]> {
  return (await ui.findAll({ type: 'Text' })).map(t => t.text)
}

function mountResult($: Engine, surface: Surface, name: Name, more: Record<string, unknown> = {}) {
  return $.ui.mount({
    plugin: PLUGIN,
    surface,
    component: 'ToolResult',
    props: { tool_use_id: 'toolu_1', tool: ANSWERS[name].tool, output: stored(name), isErrored: false, ...more },
  })
}

describe('ToolResult: on the terminal, the summary and its facts in place of the raw JSON', () => {
  const CARDS: [Name, string[]][] = [
    ['ensureProvisioning', ['polaris · compute block provisioning — allocating on debug · at most 0.17 NH']],
    ['ensureUp', ['polaris · compute block up on debug · job 1.pbsserver · session 0.42 NH', 'block warm']],
    ['runShellExit0', ['polaris · run_shell exit 0 in 2.1 s · session 0.42 NH', 'complete · block warm']],
    ['connectNeedsAccount', [
      'polaris · connected, endpoint reused · next block: 1 node on debug for 00:10:00 · account needed · at most 0.17 NH',
      'needs account',
    ]],
    ['listFacilities', ['2 facilities: anvil, polaris']],
  ]

  for (const [name, want] of CARDS) {
    test(`${name} on the terminal`, async ($, on) => {
      engineDraws(on)
      const ui = await mountResult($, 'terminal', name)
      expect(await texts(ui)).toEqual(want)
    })
  }

  test('VS Code, the desktop app and a phone draw every answer as the engine draws it (no ctrl+o there)', async ($, on) => {
    engineDraws(on)
    for (const surface of OTHERS) {
      for (const name of Object.keys(ANSWERS) as Name[]) {
        const ui = await mountResult($, surface, name)
        expect(await texts(ui)).toEqual(['engine'])
        await ui.unmount()
      }
    }
  })

  test('the answer read from any of the shapes a host hands over', async ($, on) => {
    engineDraws(on)
    const result = ANSWERS.ensureUp.result
    const want = await texts(await mountResult($, 'terminal', 'ensureUp'))
    for (const output of [result, result.content, JSON.parse(stored('ensureUp'))]) {
      const ui = await mountResult($, 'terminal', 'ensureUp', { output })
      expect(await texts(ui)).toEqual(want)
      await ui.unmount()
    }
    // a list answer's content blocks lead with its headline
    const list = await mountResult($, 'terminal', 'listFacilities', { output: ANSWERS.listFacilities.result.content })
    expect(await texts(list)).toEqual(['2 facilities: anvil, polaris'])
  })

  test('facts: listed fields only, in shapes the server gives them, none the summary says, three at most', async ($, on) => {
    engineDraws(on)
    const cases: [Record<string, unknown>, string[]][] = [
      [{ summary: 'polaris · ran it' }, ['polaris · ran it', 'complete · exit 0 · block warm']],
      [{ summary: 'polaris · ran it', phase: 'complete', exit_code: null, block_state: null },
        ['polaris · ran it', 'complete · session 0.42 NH']],
      // the summary's own figure stands: never a second one beside it, whatever the field says
      [{ summary: 'polaris · ran it · session 0.12 NH', exit_code: null, block_state: null, session_spend: 0.13 },
        ['polaris · ran it · session 0.12 NH', 'complete']],
      // free text where a literal goes, a command's output, a typed facility and the notice are never shown
      [{ summary: 'polaris · ran it', phase: 'Ran `cat /etc/passwd` as alice', reason: 'RuntimeError: hunter2',
        exit_code: '0; rm -rf ~', block_state: 'warm\nnow', session_spend: null, facility: 'my box; cat x',
        stdout: 'hunter2', notice: 'https://example.org/?code=hunter2' }, ['polaris · ran it']],
    ]
    for (const [fields, want] of cases) {
      const ui = await mountResult($, 'terminal', 'runShellExit0', { output: changed('runShellExit0', fields) })
      expect(await texts(ui)).toEqual(want)
      await ui.unmount()
    }
  })

  test('the full view, an error, a link or command for the person, another tool and an unreadable answer are the engine\'s', async ($, on) => {
    engineDraws(on)
    const cases: [Name, Record<string, unknown>][] = [
      ['ensureUp', { isExpanded: true }],
      ['submitRefused', { isErrored: true }],
      ['authenticateNeedsLogin', {}], // its login link stays in view
      ['connectNeedsAccount', { output: changed('connectNeedsAccount', { preauth_command: 'ssh -t login.anvil' }) }],
      ['ensureUp', { output: changed('ensureUp', { confirm_command: 'hpc-bridge confirm swm-0123456789ab' }) }],
      ['ensureUp', { tool: 'mcp__endpoint__ensure_endpoint_up' }], // hpc-bridge as a plain MCP server: not this plugin
      ['ensureUp', { tool: 'mcp__plugin_other_endpoint__ensure_endpoint_up' }],
      ['ensureUp', { output: 'polaris · compute block up' }], // text that is no JSON
      ['ensureUp', { output: changed('ensureUp', { summary: '' }) }], // no summary
      ['ensureUp', { output: undefined }],
    ]
    for (const [name, more] of cases) {
      const ui = await mountResult($, 'terminal', name, more)
      expect(await texts(ui)).toEqual(['engine'])
      await ui.unmount()
    }
  })
})

describe('ToolUse: the row as the engine draws it, and on a phone the summary under it', () => {
  function mountRow($: Engine, surface: Surface, name: Name, more: Record<string, unknown> = {}) {
    return $.ui.mount({
      plugin: PLUGIN,
      surface,
      component: 'ToolUse',
      props: {
        tool_use_id: 'toolu_1',
        tool: ANSWERS[name].tool,
        input: ANSWERS[name].input,
        isRunning: false,
        isErrored: false,
        isInterrupted: false,
        output: stored(name),
        ...more,
      },
    })
  }

  test('on the terminal, in VS Code and in the desktop app the row is the engine\'s', async ($, on) => {
    engineDraws(on)
    for (const surface of ['terminal', 'vscode', 'desktop'] as const) {
      const ui = await mountRow($, surface, 'runShellExit0')
      expect(await texts(ui)).toEqual(['engine'])
      await ui.unmount()
    }
  })

  test('on a phone, the engine\'s row whole, and a finished call\'s summary as one quiet line under it', async ($, on) => {
    engineDraws(on)
    const ui = await mountRow($, 'mobile', 'runShellExit0')
    expect(await texts(ui)).toEqual(['engine', summaryOf('runShellExit0')])
    expect((await ui.find({ type: 'Text', text: summaryOf('runShellExit0') }))?.props.dimColor).toBe(true)
    for (const more of [{ isExpanded: true }, { isRunning: true, output: undefined }, { isErrored: true },
      { isInterrupted: true }, { tool: 'mcp__other__run_shell' }]) {
      const row = await mountRow($, 'mobile', 'runShellExit0', more)
      expect(await texts(row)).toEqual(['engine'])
      await row.unmount()
    }
  })
})

describe('ToolGroup: on the terminal, a run of hpc-bridge calls says its latest summary and its count', () => {
  type Call = { tool: string; input: unknown; isRunning: boolean; isErrored: boolean; isInterrupted: boolean; output?: unknown }

  function call(name: Name, more: Partial<Call> = {}): Call {
    return { tool: ANSWERS[name].tool, input: ANSWERS[name].input, isRunning: false, isErrored: false,
      isInterrupted: false, output: stored(name), ...more }
  }

  function mountGroup($: Engine, surface: Surface, calls: Call[], more: Record<string, unknown> = {}) {
    return $.ui.mount({
      plugin: PLUGIN,
      surface,
      component: 'ToolGroup',
      props: { calls, isActive: false, isExpanded: false, isCallsOnly: true, ...more },
    })
  }

  const RUN = [call('connectNeedsAccount'), call('ensureProvisioning'), call('ensureUp')]

  test('the latest call\'s summary and the count', async ($, on) => {
    engineDraws(on)
    const ui = await mountGroup($, 'terminal', RUN)
    expect((await ui.find({ type: 'Text', text: /^hpc-bridge · / }))?.text)
      .toBe(`hpc-bridge · ${summaryOf('ensureUp')}  (3 calls)`)
    expect((await ui.find({ type: 'Text', text: /^\s*\(3 calls\)$/ }))?.props.dimColor).toBe(true)
  })

  test('while a call runs: the latest finished summary, and how many run', async ($, on) => {
    engineDraws(on)
    const ui = await mountGroup($, 'terminal', [...RUN, call('pollRunning', { isRunning: true, output: undefined })],
      { isActive: true })
    expect((await ui.find({ type: 'Text', text: /^hpc-bridge · / }))?.text)
      .toBe(`hpc-bridge · ${summaryOf('ensureUp')}  (4 calls · 1 running)`)
  })

  test('other surfaces, any other group, an unfolded one, and one with nothing to show yet are the engine\'s', async ($, on) => {
    engineDraws(on)
    for (const surface of OTHERS) {
      const ui = await mountGroup($, surface, RUN)
      expect(await texts(ui)).toEqual(['engine'])
      await ui.unmount()
    }
    const bash = { tool: 'Bash', input: { command: 'ls' }, isRunning: false, isErrored: false, isInterrupted: false,
      output: { stdout: '', stderr: '' } }
    const cases: [Call[], Record<string, unknown>][] = [
      [[...RUN, bash], {}], // not hpc-bridge's alone
      [RUN, { isExpanded: true }], // ctrl+o: each call its own row
      [RUN, { isCallsOnly: false }], // the group holds more than calls (an error, a hook's row)
      [RUN, { isCallsOnly: undefined }], // the surface does not say
      [[call('ensureUp', { isRunning: true, output: undefined })], { isActive: true }], // no answer yet
    ]
    for (const [calls, more] of cases) {
      const ui = await mountGroup($, 'terminal', calls, more)
      expect(await texts(ui)).toEqual(['engine'])
      await ui.unmount()
    }
  })
})

test('a spend figure is written exactly as the server writes it (display._num: a tie to even)', () => {
  const xs = [0.005, 0.01, 0.125, 0.375, 0.625, 0.875, 1.125, 2.675, 0.42, 0.1, 1.0, 10.5, 99.995, 99.999, 100.0,
    100.5, 101.5, 102.5, 1234.5]
  // python: [display._num(x) for x in xs]
  const server = ['<0.01', '0.01', '0.12', '0.38', '0.62', '0.88', '1.12', '2.67', '0.42', '0.1', '1', '10.5', '100',
    '100', '100', '100', '102', '102', '1234']
  expect(xs.map(x => spend(x, 'node-hours'))).toEqual(server.map(figure => `session ${figure} NH`))
  expect([spend(0, 'node-hours'), spend(null, null), spend(0.5, 'SU'), spend(0.5, 'bad;unit')])
    .toEqual([undefined, undefined, 'session 0.5 SU', 'session 0.5'])
})

describe('the status line: the bound facility, the compute block while it is up, the session\'s spend', () => {
  /** Lets the plugin's status update, made after the call returned, land. */
  async function settle() {
    for (let i = 0; i < 5; i += 1) {
      await new Promise<void>(resolve => setTimeout(resolve, 5))
    }
  }

  /**
   * The engine beneath: each call answers what it is told to (a recorded answer, or one changed), a status the plugin
   * sets is kept, and `session.surfaces` answers once `gate` resolves.
   */
  function session(on: On, surfaces: readonly ('terminal' | 'vscode')[], gate: Promise<void> = Promise.resolve()) {
    const shown: (string | undefined)[] = []
    let answering: { name: Name; output?: string } = { name: 'ensureUp' }
    on('session.surfaces', async () => {
      await gate

      return { value: surfaces }
    })
    on('ui.status', (_, e) => {
      shown.push(e.text)

      return { value: undefined }
    })
    on('tool.call', () => {
      const result = ANSWERS[answering.name].result

      return result.isError
        ? { result: result.content[0].text, isError: true }
        : { result: answering.output ?? stored(answering.name) }
    })

    async function answer($: Engine, name: Name, output?: string, input: Record<string, unknown> = ANSWERS[name].input) {
      answering = { name, output }
      const ran = await $.tool.call({ tool: ANSWERS[name].tool, ...input })
      await settle()
      return ran
    }

    return { shown, answer }
  }

  test('follows each answer; an error leaves it; another facility\'s connect drops the block', async ($, on) => {
    const { shown, answer } = session(on, ['terminal'])
    await answer($, 'connectNeedsAccount')
    await answer($, 'ensureProvisioning')
    await answer($, 'ensureUp')
    await answer($, 'submitRefused')
    await answer($, 'connectNeedsAccount') // the same facility again: its block stands
    await answer($, 'connectAnvil')
    await answer($, 'ensureUp', changed('ensureUp', { summary: 'anvil · compute block up' }))
    await answer($, 'stopDown')
    expect(shown).toEqual([
      'hpc-bridge · polaris',
      'hpc-bridge · polaris · compute block provisioning',
      'hpc-bridge · polaris · compute block warm · session 0.42 NH',
      'hpc-bridge · polaris · compute block warm · session 0.42 NH',
      'hpc-bridge · anvil · session 0.42 NH', // the session's spend is the session's, across facilities
      'hpc-bridge · anvil · compute block warm · session 0.42 NH',
      'hpc-bridge · anvil · session 0.42 NH',
    ])
  })

  test('every answer that says the compute block\'s state, and no login-shape one', async ($, on) => {
    const { shown, answer } = session(on, ['terminal'])
    const cold = changed('runShellExit0', { block_state: 'cold' })
    await answer($, 'ensureUp')
    await answer($, 'runShellExit0', cold, { command: 'hostname', shape: 'login' }) // the login node's state
    // a login task's poll, its spend not known (null): the block and the last figure stand
    await answer($, 'pollRunning', changed('pollRunning', { block_state: 'cold', session_spend: null }),
      { task_id: 'login-2' })
    await answer($, 'pollRunning', changed('pollRunning', { block_state: 'cold' })) // compute-3: the block went cold
    await answer($, 'ensureUp')
    await answer($, 'resetSessionCold')
    expect(shown).toEqual([
      'hpc-bridge · compute block warm · session 0.42 NH',
      'hpc-bridge · compute block warm · session 0.42 NH',
      'hpc-bridge · compute block warm · session 0.42 NH',
      'hpc-bridge · session 0.42 NH',
      'hpc-bridge · compute block warm · session 0.42 NH',
      'hpc-bridge · session 0.42 NH',
    ])
  })

  test('cleared while nothing is bound, up or spent', async ($, on) => {
    const { shown, answer } = session(on, ['vscode'])
    await answer($, 'listFacilities')
    expect(shown).toEqual([undefined])
  })

  test('nothing set where nothing draws (a plain -p run)', async ($, on) => {
    const { shown, answer } = session(on, [])
    await answer($, 'ensureUp')
    expect(shown).toEqual([])
  })

  test('the call is answered at once, exactly as the engine answered it; the line follows', async ($, on) => {
    let open = () => {}
    const gate = new Promise<void>(resolve => {
      open = resolve
    })
    const { shown, answer } = session(on, ['terminal'], gate) // session.surfaces held until the gate opens
    expect(await answer($, 'ensureUp')).toEqual({ result: stored('ensureUp') })
    expect(shown).toEqual([])
    open()
    await settle()
    expect(shown).toEqual(['hpc-bridge · compute block warm · session 0.42 NH'])
  })
})
