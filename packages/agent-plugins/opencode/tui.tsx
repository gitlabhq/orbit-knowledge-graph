/** @jsxImportSource @opentui/solid */
import { Plugin } from '@opencode/plugin/tui'

import { type Activity, OrbitUi } from './rpc.ts'

// The TUI part of the OpenCode 2 plugin. It ships as source, not bundled, because OpenCode
// compiles TUI JSX itself, so it imports nothing but rpc.ts.
//
// Activity line, above the prompt (session.composer.top), one blank line above the input:
//   running:  ◎ Exploring Orbit  Merge requests → Project   (light Orbit blue)
//   finished: ◎ Explored Orbit  Merge requests → Project    (Orbit blue, then clears)
//   failed:   ◎ Explored Orbit  Merge requests → Project · failed   (red mark)
//
// Usage bar, in the prompt footer (prompt.footer.status), once the session calls Orbit:
//   3 calls · ~34 API calls replaced · 3.2k nodes · 20 edges  ◎ GitLab Orbit
// A narrow window drops the API calls first, then the edges. Failed calls do not count.
const MARK = '◎'
const BRAND = '  ' + MARK + ' GitLab Orbit'
const ORBIT_BLUE = '#949dcb'
const ORBIT_LIGHT = '#b5dedc'
const LINGER_MS = 2500
const STALE_MS = 60_000
const SESSION_STOPPED = ['session.execution.succeeded', 'session.execution.failed', 'session.execution.interrupted']

const SIDEBAR_FROM = 120
const SIDEBAR_WIDTH = 42
const FOOTER_REST = 40

type Usage = { calls: number; apiCalls: number; nodes: number; edges: number }
type Count = { value: string; unit: string }

function sessionOf(event: unknown): string | undefined {
  const record = (value: unknown) => (typeof value === 'object' && value !== null ? (value as Record<string, unknown>) : {})
  const id = record(record(event)['data'])['sessionID'] ?? record(event)['sessionID']
  return typeof id === 'string' ? id : undefined
}

function compact(n: number): string {
  if (n < 1000) return String(n)
  if (n < 10000) return (n / 1000).toFixed(1).replace(/\.0$/, '') + 'k'
  if (n < 1e6) return Math.round(n / 1000) + 'k'
  return (n / 1e6).toFixed(1).replace(/\.0$/, '') + 'M'
}

function countsFor(usage: Usage, width: number): Count[] {
  const count = (n: number, one: string, many: string, prefix = ''): Count => ({ value: prefix + compact(n), unit: n === 1 ? one : many })
  const calls = count(usage.calls, ' call', ' calls')
  const nodes = count(usage.nodes, ' node', ' nodes')
  const edges = count(usage.edges, ' edge', ' edges')
  const full = [calls, count(usage.apiCalls, ' API call replaced', ' API calls replaced', '~'), nodes, edges]
  const room = width - (width > SIDEBAR_FROM ? SIDEBAR_WIDTH : 0) - FOOTER_REST
  const fits = (counts: Count[]) => counts.map(({ value, unit }) => value + unit).join(' · ').length + BRAND.length <= room
  return [full, [calls, nodes, edges]].find(fits) ?? [calls, nodes]
}

export default Plugin.define({
  id: 'orbit-ui.tui',
  setup(context) {
    const [state, update] = context.storage.memory('activity', {
      initial: { lines: [] as Activity[], usage: {} as Record<string, Usage>, lastSessionID: '', width: context.renderer.width },
    })
    const resize = (width: number) =>
      update((draft) => {
        draft.width = width
      })
    context.renderer.on('resize', resize)
    const timers = new Map<string, ReturnType<typeof setTimeout>>()
    // Calls whose end arrived. Events are not awaited, so a fast call's end can arrive first.
    const ended = new Set<string>()

    // Memory storage outlives a plugin reload but these timers do not, so lines left by the
    // previous instance would never clear. Start without them; the usage counts stay.
    update((draft) => {
      draft.lines = []
      draft.width = context.renderer.width
      for (const usage of Object.values(draft.usage)) usage.apiCalls ??= 0
    })

    const expire = (key: string, ms: number) => {
      clearTimeout(timers.get(key))
      timers.set(
        key,
        setTimeout(() => {
          timers.delete(key)
          ended.delete(key)
          update((draft) => {
            draft.lines = draft.lines.filter((line) => line.key !== key)
          })
        }, ms),
      )
    }

    const stop = context.client.rpc(OrbitUi).events.on('activity', ({ data }) => {
      if (data.state === 'start' && ended.has(data.key)) return
      if (data.state === 'end') ended.add(data.key)
      update((draft) => {
        draft.lines = [...draft.lines.filter((line) => line.key !== data.key), data]
        draft.lastSessionID = data.sessionID
        const hasAnswer = !data.failed || data.apiCalls !== undefined
        if (data.state === 'end' && hasAnswer) {
          const usage = draft.usage[data.sessionID] ?? { calls: 0, apiCalls: 0, nodes: 0, edges: 0 }
          draft.usage[data.sessionID] = {
            calls: usage.calls + 1,
            apiCalls: usage.apiCalls + (data.apiCalls ?? 0),
            nodes: usage.nodes + (data.nodes ?? 0),
            edges: usage.edges + (data.edges ?? 0),
          }
        }
      })
      expire(data.key, data.state === 'start' ? STALE_MS : LINGER_MS)
    })

    const stopSessions = SESSION_STOPPED.map((type) =>
      context.data.on(type, (event) => {
        const sessionID = sessionOf(event)
        update((draft) => {
          draft.lines = draft.lines.filter(
            (line) => line.state === 'end' || (sessionID !== undefined && line.sessionID !== sessionID),
          )
        })
      }),
    )

    const linesFor = (sessionID?: string) => state.lines.filter((line) => !sessionID || line.sessionID === sessionID)
    const usageFor = (sessionID?: string) => state.usage[sessionID || state.lastSessionID]

    const Line = (props: { line: Activity }) => {
      const t = context.theme
      const tone = () => (props.line.state === 'start' ? ORBIT_LIGHT : ORBIT_BLUE)
      const red = () => t.text.feedback.error?.base ?? t.text.feedback.warning.base
      return (
        <box flexDirection="row" paddingLeft={1}>
          <text fg={props.line.failed ? red() : tone()}>{MARK + ' '}</text>
          <text fg={tone()}>{props.line.state === 'start' ? props.line.active : props.line.done}</text>
          {props.line.detail ? <text fg={t.text.muted}>{'  ' + props.line.detail}</text> : null}
          {props.line.others ? <text fg={t.text.muted}>{props.line.others}</text> : null}
          {props.line.failed ? <text fg={t.text.muted}>{' · failed'}</text> : null}
        </box>
      )
    }

    const UsageBar = (props: { usage: Usage }) => {
      const muted = context.theme.text.muted
      return (
        <box flexDirection="row" flexShrink={0}>
          {countsFor(props.usage, state.width).map(({ value, unit }, i) => [
            i > 0 ? <text fg={muted} wrapMode="none" flexShrink={0}>{' · '}</text> : null,
            <text fg={ORBIT_BLUE} wrapMode="none" flexShrink={0}>{value}</text>,
            <text fg={muted} wrapMode="none" flexShrink={0}>{unit}</text>,
          ])}
          <text fg={ORBIT_BLUE} wrapMode="none" flexShrink={0}>{BRAND}</text>
        </box>
      )
    }

    // render runs once; the reads inside the JSX expressions keep each slot reactive.
    const removeLines = context.ui.slot({
      append: 'session.composer.top',
      render: (props) => (
        <box flexDirection="column" marginBottom={linesFor(props.sessionID).length > 0 ? 1 : 0}>
          {linesFor(props.sessionID).map((line) => (
            <Line line={line} />
          ))}
        </box>
      ),
    })
    const removeUsage = context.ui.slot({
      append: 'prompt.footer.status',
      render: (props) => (
        <box flexDirection="row" flexShrink={0}>
          {(usageFor(props.sessionID)?.calls ?? 0) > 0 ? <UsageBar usage={usageFor(props.sessionID)!} /> : null}
        </box>
      ),
    })

    return () => {
      stop()
      context.renderer.off('resize', resize)
      stopSessions.forEach((unsubscribe) => unsubscribe())
      removeLines?.()
      removeUsage?.()
      timers.forEach(clearTimeout)
      timers.clear()
    }
  },
})
