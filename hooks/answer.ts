// What the display mod (display.tsx) reads from one hpc-bridge tool answer: its one-line `summary` and at most three
// short facts. Plain functions, no `$`, no drawing, so each piece is easy to read and to test.
//
// The server builds the summary to be safe to show (src/hpc_bridge/display.py: one plain line from the answer's
// structured fields, never agent text, a secret, a URL or a path). A fact comes only from a field on the list below,
// and only when its value has the shape the server gives it (a status literal, a number, one of hpc-bridge's own ids):
// a command, its output, a path, a URL, a facility name as the agent typed it, and the notice are never read.

/** hpc-bridge's tools as Claude Code names them: the plugin `hpc-bridge`, its MCP server `endpoint` (.mcp.json). */
export const HPC_TOOL = /^mcp__plugin_hpc-bridge_endpoint__[a-z_]+$/

/** The tool's own name (`run_shell`) from the engine's (`mcp__plugin_hpc-bridge_endpoint__run_shell`). */
export function toolName(tool: string): string {
  return tool.slice(tool.lastIndexOf('__') + 2)
}

/** The keys hpc-bridge's agent stamp writes into a call's arguments (hooks/agent_stamp.py): the server's alone. */
const STAMP_KEYS = ['_hpcb_agent', '_hpcb_root']

/**
 * A call's input as a tool row shows it: without the agent stamp's keys. The same input when it has none (or is not
 * an object), so a row with nothing to hide is handed on as it came.
 */
export function withoutStamp(input: unknown): unknown {
  if (typeof input !== 'object' || input === null || Array.isArray(input)
    || !STAMP_KEYS.some(key => Object.hasOwn(input, key))) {
    return input
  }
  return Object.fromEntries(Object.entries(input).filter(([key]) => !STAMP_KEYS.includes(key)))
}

/** One answer as the mod shows it: the line, the facts, and the structured fields they came from. */
export type Answer = {
  summary: string
  facts: string[]
  fields: Record<string, unknown>
}

const MAX = 140 // a summary's most characters, as the server cuts it (display.MAX)
const LITERAL = /^[a-z][a-z0-9_]{0,40}$/ // a status, phase, reason or kind the server names with a literal
const SLUG = /^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/ // a registry id
const OUR_ID = /^(?:(?:batch|job|env|camp|swm|hnd)-[0-9a-f]{12}|(?:login|compute)-\d{1,9})$/ // hpc-bridge's ids
const UNIT = /^[A-Za-z][A-Za-z0-9 .-]{0,23}$/ // models.UNIT_NAME: hpc-bridge's own units and an allocation's
const SPEND_SAID = /(^|· )session (<0\.01|\d)/ // a summary that names the session's spend (display._spend)
const ASKS = ['login_url', 'preauth_command', 'confirm_command'] // what an answer gives the person to open or run

/**
 * The answer in a tool's stored output, or undefined when there is none to show (anything else: the caller draws
 * what the engine draws). Claude Code stores an MCP answer as the JSON of its structured content (a string); a host
 * may also hand over the MCP result object or its content blocks, so all three are read.
 */
export function readAnswer(output: unknown): Answer | undefined {
  try {
    const fields = structured(output, 0)
    if (fields === undefined) {
      return undefined
    }
    const summary = typeof fields.summary === 'string' ? oneLine(fields.summary) : facilitiesLine(fields)
    if (summary === undefined || summary === '') {
      return undefined
    }
    return { summary, facts: factsOf(fields, summary), fields }
  } catch {
    return undefined // a display courtesy never breaks a row
  }
}

/** The structured answer inside `output`: an object, or undefined. */
function structured(output: unknown, depth: number): Record<string, unknown> | undefined {
  if (depth > 3) {
    return undefined
  }
  if (typeof output === 'string') {
    return structured(parseJson(output), depth + 1)
  }
  if (Array.isArray(output)) {
    return fromBlocks(output, depth)
  }
  if (!isObject(output)) {
    return undefined
  }
  if (isObject(output.structuredContent)) {
    return output.structuredContent // an MCP result object
  }
  if (Array.isArray(output.content) && !('summary' in output)) {
    return fromBlocks(output.content, depth) // an MCP result object with no structured content
  }
  return output // the structured answer itself
}

/**
 * The answer in MCP content blocks: the first text block that holds a JSON object. A list answer
 * (list_facilities) leads with a plain headline block and then one JSON block per item: its headline is its summary.
 */
function fromBlocks(blocks: unknown[], depth: number): Record<string, unknown> | undefined {
  const texts = blocks.flatMap(b => (isObject(b) && b.type === 'text' && typeof b.text === 'string' ? [b.text] : []))
  const [first, ...rest] = texts
  const isList = first !== undefined && parseJson(first) === undefined && rest.length > 0
  if (isList && rest.every(text => isObject(parseJson(text)))) {
    return { summary: first }
  }
  for (const text of texts) {
    const found = structured(text, depth + 1)
    if (found !== undefined) {
      return found
    }
  }
  return undefined
}

/** list_facilities' structured answer, `{ result: [...] }`: "2 facilities: anvil, polaris", as the server words it. */
function facilitiesLine(fields: Record<string, unknown>): string | undefined {
  const items = fields.result
  if (!Array.isArray(items) || !items.every(isObject)) {
    return undefined
  }
  if (items.length === 0) {
    return 'no facility matches'
  }
  const ids = items.map(item => item.id).filter((id): id is string => typeof id === 'string' && SLUG.test(id))
  const head = `${items.length} facilit${items.length === 1 ? 'y' : 'ies'}`
  return oneLine(ids.length > 0 ? `${head}: ${ids.map(id => cut(id, 24)).join(', ')}` : head)
}

/**
 * At most three short facts from the fields the server puts first, in the answer's own order, each only when its
 * value has the shape the server gives it, and none the summary already says.
 */
function factsOf(fields: Record<string, unknown>, summary: string): string[] {
  const facts: string[] = []
  const saysSpend = SPEND_SAID.test(summary) // the server's own figure stands, never a second one beside it
  for (const [key, value] of Object.entries(fields)) {
    const fact = key === 'session_spend' && saysSpend ? undefined : factOf(key, value, fields)
    if (fact !== undefined && !says(summary, fact) && !facts.includes(fact)) {
      facts.push(fact)
    }
    if (facts.length === 3) {
      break
    }
  }
  return facts
}

function factOf(key: string, value: unknown, fields: Record<string, unknown>): string | undefined {
  switch (key) {
    case 'status':
    case 'phase':
    case 'reason':
    case 'kind':
      return words(value)
    case 'block_state':
      return words(value) && `block ${words(value)}`
    case 'exit_code':
      return Number.isInteger(value) ? `exit ${value}` : undefined
    case 'session_spend':
      return spend(value, fields.session_spend_unit)
    case 'reused':
      return value === true ? 'endpoint reused' : undefined
    case 'tasks':
      return count(value, 'task')
    case 'in_flight':
      return Number.isInteger(value) ? `${value} in flight` : undefined
    case 'mode':
      return words(value) && `mode ${words(value)}`
    case 'handle':
      return ourId(value)
    case 'job':
      return isObject(value) ? ourId(value.job_id) : undefined
    case 'campaign':
      return isObject(value) ? ourId(value.campaign_id) : undefined
    case 'swarm':
      return isObject(value) ? ourId(value.swarm_id) : undefined
    default:
      return undefined // every other field (a command, output, a path, a URL, a typed name, the notice) is never shown
  }
}

/**
 * Whether the answer gives the person something to open or run themselves (a login link, an SSH command for their
 * own terminal, a swarm's confirm command): such a result is never drawn in brief, so nothing they need is behind a key.
 */
export function asksThePerson(answer: Answer): boolean {
  return ASKS.some(key => typeof answer.fields[key] === 'string' && answer.fields[key] !== '')
}

// ---- the CLI's folded group line -----------------------------------------------------------------------------------

/** One call of a folded group, as the engine hands it over (ToolGroupCall). */
export type GroupCall = { tool: string; isRunning: boolean; isErrored: boolean; isInterrupted: boolean; output?: unknown }

/**
 * Claude Code's own steps that ride in a run of MCP calls: loading a deferred tool's schema before its first call
 * (seen live, 2026-12-15: `[ToolSearch, …list_facilities]`), and waiting for MCP servers to connect.
 */
const LOADERS: readonly string[] = ['ToolSearch', 'WaitForMcpServers']

/**
 * The hpc-bridge calls of a folded run, when the run holds nothing else but Claude Code's loaders; undefined for a
 * run with any other tool (Bash, Read, …), or with no hpc-bridge call at all.
 */
export function ourCalls<C extends GroupCall>(calls: readonly C[]): C[] | undefined {
  const rest = calls.filter(call => !LOADERS.includes(call.tool))
  return rest.length > 0 && rest.every(call => HPC_TOOL.test(call.tool)) ? rest : undefined
}

/**
 * The line for a run of hpc-bridge calls: the latest finished call's summary, and how many calls the run holds
 * (`3 calls`, `3 calls · 1 running`). Undefined while no call has an answer to show: the engine's own line stands.
 */
export function groupLine(calls: readonly GroupCall[]): { summary: string; count: string } | undefined {
  const latest = [...calls]
    .reverse()
    .filter(call => !call.isRunning && !call.isErrored && !call.isInterrupted)
    .map(call => readAnswer(call.output))
    .find(answer => answer !== undefined)
  if (latest === undefined) {
    return undefined
  }
  const running = calls.filter(call => call.isRunning).length
  const count = `${calls.length} call${calls.length === 1 ? '' : 's'}${running > 0 ? ` · ${running} running` : ''}`
  return { summary: latest.summary, count }
}

// ---- the line above the prompt --------------------------------------------------------------------------------------

/** A compute block that is worth a word: up, or coming up. */
type Block = 'warm' | 'provisioning'

/**
 * What the line above the prompt says, kept between answers: the facility connected last, the compute block of each
 * connected facility (undefined: none up), and the session's spend above 0 (the session's, across facilities). The block
 * of a server bound to nothing, whose answers name no facility, is under NOT_SEEN until a connect.
 */
export type Bound = { facility?: string; blocks?: Readonly<Record<string, Block | undefined>>; spend?: string }

const NOT_SEEN = ''

/**
 * The one-word heads the server starts a summary with when it names no facility (display.py; test_display_mod.py checks
 * the two against each other). They have the shape of a facility's id and are none.
 */
export const STATUS_HEADS: readonly string[] = ['busy', 'connected', 'refused', 'stopped']

/** What `bound` becomes after a successful answer to `tool`, called with `input`. */
export function nextBound(bound: Bound, tool: string, input: unknown, answer: Answer): Bound {
  const next = { ...bound }
  const f = answer.fields
  // connect_facility names the facility first in its summary only once it bound it (needs_account, provisioning);
  // its `facility` field echoes what the call typed and is never read. The other facilities keep their blocks.
  if (tool === 'connect_facility' && (f.phase === 'needs_account' || f.phase === 'provisioning')) {
    next.facility = leadOf(answer)
    const { [NOT_SEEN]: _, ...blocks } = bound.blocks ?? {}
    next.blocks = next.facility === undefined || Object.hasOwn(blocks, next.facility)
      ? blocks
      : { ...blocks, [next.facility]: undefined }
  }
  // Every answer that says the block's state (ensure_endpoint_up, stop_endpoint, teardown_endpoint, run_shell,
  // poll_task, reset_session), on the compute shape: the default, and a stop's or teardown's.
  const state = f.block_state
  const on = leadOf(answer) ?? (isFacilityNamed(input) ? undefined : next.facility ?? NOT_SEEN)
  if (on !== undefined && isForBlock(input) && (state === 'warm' || state === 'provisioning' || state === 'cold')) {
    next.blocks = { ...next.blocks, [on]: state === 'cold' ? undefined : state }
  }
  if (typeof f.session_spend === 'number') {
    next.spend = spend(f.session_spend, f.session_spend_unit) // (null: not known, and the last figure stands)
  }
  return next
}

/**
 * The facility an answer is about: the server puts it first in the summary, before what it has to say, whichever way
 * the call was placed (the facility it named, the one a task's id is on, the default). Undefined when it named none.
 */
function leadOf(answer: Answer): string | undefined {
  const [lead, said] = answer.summary.split(' · ', 2)
  return lead !== undefined && said !== undefined && SLUG.test(lead) && !STATUS_HEADS.includes(lead) ? lead : undefined
}

/** Whether the call named a facility. An answer that then names none refused it: it says nothing of another's block. */
function isFacilityNamed(input: unknown): boolean {
  return isObject(input) && typeof input.facility === 'string'
}

/**
 * Whether the call was for the facility's compute block: not one on the login shape (its `shape`, or a poll of a
 * `login-N` task), nor one on a swarm's node (its `node`, or a poll of an `hnd-….n` task). Compared, never shown.
 */
function isForBlock(input: unknown): boolean {
  if (!isObject(input)) {
    return true
  }
  const task = typeof input.task_id === 'string' ? input.task_id : ''
  return input.shape !== 'login' && typeof input.node !== 'string' && !/^(login|hnd)-/.test(task)
}

/**
 * The line above the prompt, or undefined (no line) while nothing is bound, up or spent: the facility connected last
 * and its block, then each other facility with one (`delta: block warm`), then the spend.
 */
export function bandText(bound: Bound): string | undefined {
  const here = bound.facility ?? NOT_SEEN
  const blocks = Object.entries(bound.blocks ?? {}).filter(([, block]) => block !== undefined)
  const parts = [
    bound.facility,
    ...blocks.filter(([facility]) => facility === here).map(([, block]) => `compute block ${block}`),
    ...blocks.filter(([facility]) => facility !== here).map(([facility, block]) => `${facility}: block ${block}`),
    bound.spend,
  ].filter((part): part is string => part !== undefined)
  return parts.length > 0 ? ['hpc-bridge', ...parts].join(' · ') : undefined
}

// ---- the safe pieces -----------------------------------------------------------------------------------------------

/** A literal in words (`needs_account` → `needs account`); free text is not shown. */
function words(value: unknown): string | undefined {
  return typeof value === 'string' && LITERAL.test(value) ? value.replace(/_/g, ' ') : undefined
}

function ourId(value: unknown): string | undefined {
  return typeof value === 'string' && OUR_ID.test(value) ? value : undefined
}

function count(value: unknown, noun: string): string | undefined {
  return Number.isInteger(value) ? `${value} ${noun}${value === 1 ? '' : 's'}` : undefined
}

/** The session's spend above 0, as the server words it: `session 0.42 NH`. */
export function spend(value: unknown, unit: unknown): string | undefined {
  if (typeof value !== 'number' || !Number.isFinite(value) || value <= 0) {
    return undefined
  }
  return `session ${figure(value)} ${unitOf(unit)}`.trimEnd()
}

/** A spend figure exactly as the server writes one (display._num): two decimals, `<0.01` for a little. */
function figure(x: number): string {
  if (x < 0.01) {
    return '<0.01'
  }
  return x < 100 ? fixed(x, 2).replace(/0+$/, '').replace(/\.$/, '') : fixed(x, 0)
}

/**
 * `x` to `places` decimals as Python's `format(x, '.2f')` writes it: from the double's exact value, a tie to even
 * (0.125 → 0.12, 102.5 → 102), where JavaScript's toFixed rounds a tie up. For 0 ≤ x < 1e21.
 */
function fixed(x: number, places: number): string {
  const [whole = '0', frac = ''] = x.toFixed(100).split('.') // every digit of the double
  const digits = whole + frac.slice(0, places)
  const rest = frac.slice(places)
  const isOdd = Number(digits[digits.length - 1]) % 2 === 1
  const isUp = rest[0] !== undefined && (rest[0] > '5' || (rest[0] === '5' && (/[1-9]/.test(rest.slice(1)) || isOdd)))
  const n = (BigInt(digits) + (isUp ? 1n : 0n)).toString().padStart(places + 1, '0')
  return places === 0 ? n : `${n.slice(0, -places)}.${n.slice(-places)}`
}

/** A spend unit, short: node-hours → NH (display._unit). */
function unitOf(unit: unknown): string {
  if (unit === undefined || unit === null || unit === 'node-hours') {
    return 'NH'
  }
  return typeof unit === 'string' && UNIT.test(unit) ? unit : ''
}

/** Whether the summary already says `fact`, as whole words. */
function says(summary: string, fact: string): boolean {
  const escaped = fact.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')
  return new RegExp(`(^|[^A-Za-z0-9_])${escaped}($|[^A-Za-z0-9_])`).test(summary)
}

/** One plain line of at most MAX characters: control characters out, cut at a word with `…`. */
export function oneLine(text: string): string {
  const line = text.replace(/[\u0000-\u001f\u007f]/g, ' ').replace(/\s+/g, ' ').trim()
  if (line.length <= MAX) {
    return line
  }
  const head = line.slice(0, MAX - 1)
  const word = head.lastIndexOf(' ')
  return `${(word > 0 ? head.slice(0, word) : head).replace(/[\s·—,]+$/, '')}…`
}

function cut(text: string, n: number): string {
  return text.length <= n ? text : `${text.slice(0, n - 1)}…`
}

function parseJson(text: string): unknown {
  try {
    return JSON.parse(text)
  } catch {
    return undefined
  }
}

function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value)
}
