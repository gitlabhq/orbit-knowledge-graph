import { readFileSync } from 'node:fs'

import { Plugin, type ToolExecuteAfter, type ToolExecuteBefore, type ToolResult } from '@opencode/plugin'

import { COMMAND_LABELS, QUERY_LABEL, describeOrbitCall, othersText } from '../core/calls.ts'
import { queriesOfInput } from '../core/cypher.ts'
import { usageOf } from '../core/stats.ts'
import { type Activity, OrbitUi } from './rpc.ts'

function resultText(result: ToolResult): string {
  if (typeof result.content === 'string' && result.content) return result.content
  if (Array.isArray(result.content)) {
    const text = result.content.flatMap((part) => (part.type === 'text' && typeof part.text === 'string' ? [part.text] : []))
    if (text.length) return text.join('\n')
  }
  return typeof result.output === 'string' ? result.output : ''
}

type ShellOutput = { output?: unknown; exit?: unknown; exitCode?: unknown; truncated?: unknown; fullOutputPath?: unknown }

function shellOutput(result: ToolResult): ShellOutput {
  return typeof result.output === 'object' && result.output !== null ? result.output : {}
}

function exitOf(result: ToolResult): unknown {
  const { exit, exitCode } = shellOutput(result)
  return exit ?? exitCode ?? result.metadata?.['exit']
}

function exitedWithError(result: ToolResult): boolean {
  const exit = exitOf(result)
  return typeof exit === 'number' && exit !== 0
}

const NO_MATCH_EXIT = 1
const EMPTY_OUTPUT = new Set(['', '(no output)'])
const NO_MATCH_REASON = /^orbit: no [^\n]* match(?:ed)?\b/m
const SEARCH_ERROR = /^(?:Error:|orbit: GitLab search (?:failed|skipped):|orbit: no such path )/m

function foundNothing(label: string, result: ToolResult): boolean {
  if (label !== COMMAND_LABELS.grep?.done || exitOf(result) !== NO_MATCH_EXIT) return false
  const text = String(shellOutput(result).output ?? resultText(result)).trim()
  return EMPTY_OUTPUT.has(text) || (NO_MATCH_REASON.test(text) && !SEARCH_ERROR.test(text))
}

const SAVED_OUTPUT = /full output saved to ([^\]]+)\]\s*$/

function responseText(result: ToolResult): string | null {
  const shown = resultText(result)
  const { truncated, fullOutputPath } = shellOutput(result)
  if (truncated !== true) return shown
  const path = typeof fullOutputPath === 'string' ? fullOutputPath : shown.match(SAVED_OUTPUT)?.[1]
  if (!path) return null
  try {
    return readFileSync(path.trim(), 'utf8')
  } catch {
    return null
  }
}

function activityOf(event: ToolExecuteBefore | ToolExecuteAfter, state: Activity['state']): Activity | null {
  const call = describeOrbitCall(event.tool, event.input)
  if (!call) return null
  const activity: Activity = {
    key: event.id,
    state,
    active: call.active,
    done: call.label,
    detail: call.detail,
    ...(call.others?.length ? { others: othersText(call) } : {}),
    sessionID: event.sessionID,
  }
  if (!('status' in event)) return activity
  if (event.status === 'error') return { ...activity, failed: true }
  const failed = exitedWithError(event.result) && !foundNothing(call.label, event.result)
  const finished: Activity = failed ? { ...activity, failed } : activity
  const queries = queriesOfInput(event.input)
  if (call.label !== QUERY_LABEL && queries.length === 0) return finished
  const text = responseText(event.result)
  if (text === null) return finished
  const usage = usageOf(queries, text)
  return failed && usage.apiCalls === 0 ? finished : { ...finished, ...usage }
}

export default Plugin.define({
  id: 'orbit-ui',
  async setup(ctx) {
    const rpc = await ctx.rpc.register(OrbitUi, {})
    // Never awaited and never thrown: the UI must not slow down or fail a tool call.
    const send = (event: ToolExecuteBefore | ToolExecuteAfter, state: Activity['state']) => {
      try {
        const activity = activityOf(event, state)
        if (activity) rpc.events.emit('activity', activity).catch(() => {})
      } catch {}
    }
    await ctx.tool.hook('execute.before', (event) => send(event, 'start'))
    await ctx.tool.hook('execute.after', (event) => send(event, 'end'))
  },
})
