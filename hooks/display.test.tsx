// The display mod (display.tsx) on recorded hpc-bridge answers (display.fixtures.ts), on every surface.
// Run: claude plugin test .   (from the repository root, which is the plugin's folder; Claude Code only, not in CI)
import { describe, expect, test } from 'claude-code/testing'
import type { Engine } from 'claude-code/testing'
import type { On } from 'claude-code'

import { ourCalls, spend } from './answer'
import { ANSWERS } from './display.fixtures'

const PLUGIN = 'hpc-bridge'
const OTHERS = ['vscode', 'desktop', 'mobile'] as const // no ctrl+o there: the answer is drawn as the engine draws it
const ALL = ['terminal', ...OTHERS] as const
type Surface = (typeof ALL)[number]
type Name = keyof typeof ANSWERS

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
      // an allocation's own unit (Delta's GPU-hours, ACCESS's SU) reads as one; what is no unit's name is left out
      [{ summary: 'delta · ran it', exit_code: null, block_state: null, session_spend: 0.53,
        session_spend_unit: 'GPU-hours' }, ['delta · ran it', 'complete · session 0.53 GPU-hours']],
      [{ summary: 'anvil · ran it', exit_code: null, block_state: null, session_spend: 12, session_spend_unit: 'SU' },
        ['anvil · ran it', 'complete · session 12 SU']],
      [{ summary: 'anvil · ran it', exit_code: null, block_state: null, session_spend: 12,
        session_spend_unit: 'SU; rm -rf ~' }, ['anvil · ran it', 'complete · session 12']],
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

  test('on every surface the row never shows the agent stamp\'s keys; the rest of its input is as it came', async ($, on) => {
    on('ui.render', { component: 'ToolUse' }, ($, e) => { // the engine's row, drawn from the input it is handed
      const { Text } = $.ui.resolve(e)

      return <Text>{`row ${JSON.stringify(e.props.input)}`}</Text>
    })
    const stamped = { command: 'hostname', _hpcb_agent: 'agent-0001', _hpcb_root: 'root-0001' }
    for (const surface of ALL) {
      for (const more of [{}, { isRunning: true, output: undefined }, { isExpanded: true }]) {
        const ui = await mountRow($, surface, 'runShellExit0', { input: stamped, ...more })
        const shown = await texts(ui)
        expect(shown[0]).toBe(`row ${JSON.stringify({ command: 'hostname' })}`)
        expect(shown.some(text => text.includes('_hpcb_'))).toBe(false)
        await ui.unmount()
      }
    }
    const plain = await mountRow($, 'terminal', 'runShellExit0') // nothing to hide: the input as it came
    expect(await texts(plain)).toEqual([`row ${JSON.stringify(ANSWERS.runShellExit0.input)}`])
    await plain.unmount()
  })
})

describe('ToolGroup: on the terminal, a run of hpc-bridge calls says its latest summary and its count', () => {
  /** Claude Code's own steps in a run of MCP calls: a deferred tool's schema loaded, MCP servers waited for. */
  const LOADER = (tool: 'ToolSearch' | 'WaitForMcpServers', more: Partial<Call> = {}): Call => ({
    tool, input: { query: 'select:x' }, isRunning: false, isErrored: false, isInterrupted: false,
    output: { matches: [], query: 'select:x', total_deferred_tools: 1 }, ...more,
  })
  const BASH: Call = { tool: 'Bash', input: { command: 'ls' }, isRunning: false, isErrored: false,
    isInterrupted: false, output: { stdout: '', stderr: '' } }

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

  test('Claude Code\'s loaders in the run are passed over, and only hpc-bridge\'s calls counted', async ($, on) => {
    engineDraws(on)
    const cases: [Call[], string][] = [
      // seen live (2026-12-15): the deferred tool's schema loaded just before its first call
      [[LOADER('ToolSearch'), call('listFacilities')], `hpc-bridge · ${summaryOf('listFacilities')}  (1 call)`],
      [[LOADER('WaitForMcpServers'), LOADER('ToolSearch'), ...RUN],
        `hpc-bridge · ${summaryOf('ensureUp')}  (3 calls)`],
      [[LOADER('ToolSearch'), ...RUN, LOADER('ToolSearch', { isRunning: true, output: undefined })],
        `hpc-bridge · ${summaryOf('ensureUp')}  (3 calls)`], // a loader that runs is no call of hpc-bridge's
    ]
    for (const [calls, want] of cases) {
      const ui = await mountGroup($, 'terminal', calls)
      expect((await ui.find({ type: 'Text', text: /^hpc-bridge · / }))?.text).toBe(want)
      await ui.unmount()
    }
  })

  test('a run is hpc-bridge\'s when nothing but Claude Code\'s loaders rides with its calls', () => {
    const ours = call('listFacilities')
    expect(ourCalls([LOADER('ToolSearch'), ours])).toEqual([ours])
    expect(ourCalls([LOADER('ToolSearch')])).toBeUndefined() // a loader alone is no run of hpc-bridge's
    expect(ourCalls([LOADER('ToolSearch'), ours, BASH])).toBeUndefined()
    expect(ourCalls([])).toBeUndefined()
  })

  test('other surfaces, any other group, an unfolded one, and one with nothing to show yet are the engine\'s', async ($, on) => {
    engineDraws(on)
    for (const surface of OTHERS) {
      const ui = await mountGroup($, surface, RUN)
      expect(await texts(ui)).toEqual(['engine'])
      await ui.unmount()
    }
    const cases: [Call[], Record<string, unknown>][] = [
      [[...RUN, BASH], {}], // not hpc-bridge's alone
      [[LOADER('ToolSearch'), call('listFacilities'), BASH], {}], // a loader passes; Bash does not
      [[LOADER('ToolSearch'), BASH], {}], // no hpc-bridge call at all
      [[LOADER('ToolSearch')], {}], // Claude Code's loader alone
      [[LOADER('ToolSearch'), call('listFacilities', { isRunning: true, output: undefined })], { isActive: true }],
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

describe('the band above the prompt: the bound facility, the compute block while it is up, the session\'s spend', () => {
  const BAND = {
    hasSurvey: false, isCollapsed: false, isWorking: false, maxRows: 10, bodyColumns: 100,
    scroll: { offset: 0, bodyRows: 10 }, view: {},
  }

  /**
   * The engine beneath: each call answers what it is told to (a recorded answer, or one changed); the band is
   * mounted on each surface named (`engineDraws` stands for what the engine draws there: no row of the plugin's).
   */
  async function session($: Engine, on: On, surfaces: readonly Surface[] = ['terminal']) {
    let answering: { name: Name; output?: string } = { name: 'ensureUp' }
    engineDraws(on)
    on('tool.call', () => {
      const result = ANSWERS[answering.name].result

      return result.isError
        ? { result: result.content[0].text, isError: true }
        : { result: answering.output ?? stored(answering.name) }
    })
    const bands = []
    for (const surface of surfaces) {
      bands.push(await $.ui.mount({ plugin: PLUGIN, surface, component: 'AbovePrompt', props: BAND }))
    }
    const band = bands[0]!

    /** The band's row after this call: its text, or undefined where the plugin draws none (the engine's `engine`). */
    async function answer(name: Name, output?: string, input: Record<string, unknown> = ANSWERS[name].input) {
      answering = { name, output }
      const ran = await $.tool.call({ tool: ANSWERS[name].tool, ...input })
      return { ran, row: await row() }
    }

    async function row(): Promise<string | undefined> {
      const [text] = await texts(band)
      return text === 'engine' ? undefined : text
    }

    return { band, bands, answer, row }
  }

  test('follows each answer; an error leaves it; another facility\'s connect keeps the block of the first', async ($, on) => {
    const { answer, row } = await session($, on)
    const rows = [await row()]
    for (const [name, output] of [['connectNeedsAccount'], ['ensureProvisioning'], ['ensureUp'], ['submitRefused'],
      ['connectNeedsAccount'], ['connectAnvil'], ['ensureUp', changed('ensureUp', { summary: 'anvil · compute block up' })],
      ['stopDown']] as [Name, string?][]) {
      rows.push((await answer(name, output)).row)
    }
    expect(rows).toEqual([
      undefined, // nothing to say yet: no row
      'hpc-bridge · polaris',
      'hpc-bridge · polaris · compute block provisioning',
      'hpc-bridge · polaris · compute block warm · session 0.42 NH',
      'hpc-bridge · polaris · compute block warm · session 0.42 NH', // an error leaves it
      'hpc-bridge · polaris · compute block warm · session 0.42 NH', // the same facility again: its block stands
      // the session's spend is the session's, across facilities, and polaris still has its block
      'hpc-bridge · anvil · polaris: block warm · session 0.42 NH',
      'hpc-bridge · anvil · compute block warm · polaris: block warm · session 0.42 NH',
      'hpc-bridge · anvil · compute block warm · session 0.42 NH', // the stop answered for polaris (its summary's lead)
    ])
  })

  test('each facility has its own block: a call for one, named or by a task\'s id, never changes another\'s', async ($, on) => {
    const { answer } = await session($, on)
    const on_ = (name: Name, facility: string, fields: Record<string, unknown> = {}) =>
      changed(name, { summary: `${facility} · an answer`, session_spend: null, ...fields })
    const rows = []
    for (const [name, output, input] of [
      ['connectNeedsAccount'], // polaris
      ['connectAnvil'],
      ['ensureUp', on_('ensureUp', 'polaris'), { facility: 'polaris' }], // named: polaris's block, anvil stays bound
      ['ensureProvisioning', on_('ensureProvisioning', 'anvil'), {}], // names none: anvil's
      ['pollRunning', on_('pollRunning', 'polaris', { block_state: 'cold' }), { task_id: 'compute-3' }], // by its id
      ['ensureUp', on_('ensureUp', 'delta'), { facility: 'delta' }], // connected before the mod was loaded
      ['pollRunning', on_('pollRunning', 'aces', { block_state: 'cold' }), { task_id: 'compute-9' }], // …so was this one
      ['stopDown', on_('stopDown', 'not one of ours'), { facility: 'elsewhere' }], // cannot be placed: nothing changes
      ['stopDown', on_('stopDown', 'anvil'), {}],
    ] as [Name, string?, Record<string, unknown>?][]) {
      rows.push((await answer(name, output, input)).row)
    }
    expect(rows).toEqual([
      'hpc-bridge · polaris',
      'hpc-bridge · anvil',
      'hpc-bridge · anvil · polaris: block warm',
      'hpc-bridge · anvil · compute block provisioning · polaris: block warm',
      'hpc-bridge · anvil · compute block provisioning',
      'hpc-bridge · anvil · compute block provisioning · delta: block warm',
      'hpc-bridge · anvil · compute block provisioning · delta: block warm', // aces has none: anvil's stands
      'hpc-bridge · anvil · compute block provisioning · delta: block warm',
      'hpc-bridge · anvil · delta: block warm',
    ])
  })

  test('a status word at the head of an answer is never taken for a facility', async ($, on) => {
    // the server was restarted, so it is bound to none and its answers name none: the block shown is the one meant
    const { answer } = await session($, on)
    const up = 'hpc-bridge · polaris · compute block warm · session 0.42 NH'
    const said = (name: Name, summary: string, block_state: string) => changed(name, { summary, block_state })
    await answer('connectNeedsAccount')
    for (const [name, summary, input] of [
      ['stopDown', 'stopped · session 0.42 NH', {}],
      ['stopDown', 'stopped', {}],
      ['ensureUp', 'refused · no facility is connected', {}],
      ['ensureUp', 'busy · another call is still running', {}],
      ['runShellExit0', 'refused', { command: 'hostname' }],
    ] as [Name, string, Record<string, unknown>][]) {
      expect((await answer('ensureUp')).row).toBe(up)
      expect((await answer(name, said(name, summary, 'warm'), input)).row).toBe(up) // no `refused: block warm` beside it
      expect((await answer(name, said(name, summary, 'cold'), input)).row).toBe('hpc-bridge · polaris · session 0.42 NH')
    }
    // a call that named a facility the server does not have was refused: nothing changed on the one shown
    await answer('ensureUp')
    expect((await answer('stopDown', said('stopDown', 'refused · not connected', 'cold'), { facility: 'delta' })).row).toBe(up)
  })

  test('before any connect was seen, a block is its facility\'s, as the answer names it', async ($, on) => {
    // a facility pinned at startup (HPC_BRIDGE_MACHINE), or the mod reloaded with a block up
    const { answer } = await session($, on)
    const rows = [
      (await answer('ensureUp')).row,
      (await answer('connectAnvil')).row, // its block still bills
      (await answer('stopDown', undefined, { facility: 'polaris' })).row,
    ]
    expect(rows).toEqual([
      'hpc-bridge · polaris: block warm · session 0.42 NH',
      'hpc-bridge · anvil · polaris: block warm · session 0.42 NH',
      'hpc-bridge · anvil · session 0.42 NH',
    ])
  })

  test('a call that named its facility another way: the answer\'s own name for it counts', async ($, on) => {
    const { answer } = await session($, on)
    await answer('ensureUp', undefined, { facility: 'alcf:polaris' })
    expect((await answer('connectAnvil')).row).toBe('hpc-bridge · anvil · polaris: block warm · session 0.42 NH')
    expect((await answer('stopDown', undefined, { facility: 'alcf:polaris' })).row).toBe('hpc-bridge · anvil · session 0.42 NH')
  })

  test('a server bound to nothing: its block has no name, and the first connect takes its place', async ($, on) => {
    const { answer } = await session($, on)
    const up = changed('ensureUp', { summary: 'compute block up · job 1.pbsserver' })
    expect((await answer('ensureUp', up)).row).toBe('hpc-bridge · compute block warm · session 0.42 NH')
    expect((await answer('connectAnvil')).row).toBe('hpc-bridge · anvil · session 0.42 NH')
  })

  test('a dim row of its own, on any surface that draws the band; no warning, no second name', async ($, on) => {
    const { bands, answer } = await session($, on, ALL)
    await answer('ensureUp')
    for (const band of bands) {
      const text = await band.find({ type: 'Text' })
      expect(text?.text).toBe('hpc-bridge · polaris: block warm · session 0.42 NH')
      expect(text?.props.dimColor).toBe(true)
    }
  })

  test('every answer that says the compute block\'s state, and no login-shape one', async ($, on) => {
    const { answer } = await session($, on)
    const cold = changed('runShellExit0', { block_state: 'cold' })
    const rows = [
      (await answer('ensureUp')).row,
      (await answer('runShellExit0', cold, { command: 'hostname', shape: 'login' })).row, // the login node's state
      // a login task's poll, its spend not known (null): the block and the last figure stand
      (await answer('pollRunning', changed('pollRunning', { block_state: 'cold', session_spend: null }),
        { task_id: 'login-2' })).row,
      (await answer('pollRunning', changed('pollRunning', { block_state: 'cold' }))).row, // compute-3: gone cold
      (await answer('ensureUp')).row,
      (await answer('resetSessionCold')).row,
    ]
    expect(rows).toEqual([
      'hpc-bridge · polaris: block warm · session 0.42 NH',
      'hpc-bridge · polaris: block warm · session 0.42 NH',
      'hpc-bridge · polaris: block warm · session 0.42 NH',
      'hpc-bridge · session 0.42 NH',
      'hpc-bridge · polaris: block warm · session 0.42 NH',
      'hpc-bridge · session 0.42 NH',
    ])
  })

  test('a command on a swarm\'s node says nothing of the facility\'s own block', async ($, on) => {
    const { answer } = await session($, on)
    await answer('connectNeedsAccount')
    const rows = [
      (await answer('runShellExit0', undefined, { command: 'hostname', node: 'hnd-0123456789ab' })).row,
      (await answer('pollRunning', undefined, { task_id: 'hnd-0123456789ab.1' })).row,
    ]
    expect(rows).toEqual(['hpc-bridge · polaris · session 0.42 NH', 'hpc-bridge · polaris · session 0.42 NH'])
  })

  test('no row while nothing is bound, up or spent, or while a survey holds the band', async ($, on) => {
    const { answer, band, row } = await session($, on)
    expect((await answer('listFacilities')).row).toBeUndefined()
    await answer('ensureUp')
    expect(await row()).toBeDefined()
    await band.redraw({ ...BAND, hasSurvey: true })
    expect(await row()).toBeUndefined()
  })

  test('the call is answered exactly as the engine answered it', async ($, on) => {
    const { answer } = await session($, on)
    expect((await answer('ensureUp')).ran).toEqual({ result: stored('ensureUp') })
  })
})

describe('the diagnostic (HPC_BRIDGE_DISPLAY_DEBUG=1): each folded run and what the mod did with it', () => {
  /** A session started with the flag set or not; every line the plugin logs, and where it sent it. */
  async function start($: Engine, on: On, flag: string | undefined) {
    const logged: { text: string; to: string }[] = []
    on('env.get', (_, e) => ({ value: e.name === 'HPC_BRIDGE_DISPLAY_DEBUG' ? flag : undefined }))
    on('ui.log', (_, e) => {
      logged.push({ text: e.text, to: e.to })

      return { value: undefined }
    })
    on('session.start', (_, e) => ({ cwd: e.cwd }))
    engineDraws(on)
    await $.session.start({ cwd: '/', surface: 'terminal', isInteractive: true })
    return logged
  }

  const LOADER = { tool: 'ToolSearch', input: { query: 'select:secret-query' }, isRunning: false, isErrored: false,
    isInterrupted: false, output: 'secret loader text' }
  const BASH = { tool: 'Bash', input: { command: 'cat secret' }, isRunning: false, isErrored: false,
    isInterrupted: false, output: { stdout: 'secret', stderr: '' } }
  const OURS = { tool: ANSWERS.connectNeedsAccount.tool, input: { facility: 'secret-input' }, isRunning: false,
    isErrored: false, isInterrupted: false, output: stored('connectNeedsAccount') }

  function group($: Engine, calls: unknown[]) {
    return $.ui.mount({ plugin: PLUGIN, surface: 'terminal', component: 'ToolGroup',
      props: { calls: calls as typeof OURS[], isActive: false, isExpanded: false, isCallsOnly: true } })
  }

  test('with the flag: the run\'s tool names and flags, and who drew it, to the debug log; never an input or output', async ($, on) => {
    const logged = await start($, on, '1')
    await group($, [LOADER, OURS, OURS])
    await group($, [OURS, BASH])
    expect(logged.every(l => l.to === 'debug')).toBe(true)
    expect(logged.map(l => l.text)).toEqual([
      `hpc-bridge display: ToolGroup surface=terminal active=false expanded=false callsOnly=true `
        + `calls=[ToolSearch, ${OURS.tool} readable, ${OURS.tool} readable] drawn=hpc-bridge (2 calls)`,
      `hpc-bridge display: ToolGroup surface=terminal active=false expanded=false callsOnly=true `
        + `calls=[${OURS.tool} readable, Bash] drawn=engine`,
    ])
    expect(logged.map(l => l.text).join('\n')).not.toMatch(/secret|polaris/)
  })

  test('without the flag: nothing logged', async ($, on) => {
    const logged = await start($, on, undefined)
    await group($, [LOADER, OURS])
    expect(logged).toEqual([])
  })
})
