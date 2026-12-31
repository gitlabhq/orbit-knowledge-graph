import { expect, mock, test } from 'bun:test'
import { mkdtempSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

import type { PluginContext, ToolExecuteAfter, ToolExecuteBefore } from '@opencode/plugin'

import type { Activity } from './rpc.ts'

mock.module('@opencode/plugin', () => ({ Plugin: { define: <T>(definition: T) => definition } }))
mock.module('@opencode/plugin/rpc', () => ({ Rpc: { define: <T>(definition: T) => definition } }))

const { default: plugin } = await import('./index.ts')

type Hooks = {
  before: (event: ToolExecuteBefore) => Promise<void> | void
  after: (event: ToolExecuteAfter) => Promise<void> | void
}

async function load(emit: (activity: Activity) => Promise<void> = async () => {}) {
  const sent: Activity[] = []
  const hooks: Partial<Hooks> = {}
  const ctx = {
    rpc: {
      register: async () => ({
        events: {
          emit: (_name: string, activity: Activity) => {
            sent.push(activity)
            return emit(activity)
          },
        },
      }),
    },
    tool: {
      hook: async (name: string, callback: unknown) => {
        if (name === 'execute.before') hooks.before = callback as Hooks['before']
        if (name === 'execute.after') hooks.after = callback as Hooks['after']
      },
    },
  } as unknown as PluginContext
  await plugin.setup(ctx)
  return { sent, hooks: hooks as Hooks }
}

function call(command: string, tool = 'shell', id = 'call-1'): ToolExecuteBefore {
  return { tool, id, sessionID: 'ses-1', messageID: 'msg-1', agent: 'build', input: { command } }
}

const TRAVERSAL = `query_type: traversal
nodes:
  MergeRequest[20]{id,iid}:
    1,2
  Project[1]{id}:
    3
edges[20]{from,from_id,type,to,to_id}:
  MergeRequest,1,IN_PROJECT,Project,3
pagination:
  has_more: false`

const AGGREGATION = `query_type: aggregation
columns[1]{name,function,target}:
  n,count,mr
group_columns[1]{name,kind,node,property,entity}:
  mr_state,property,mr,state,MergeRequest
rows[2]{mr_state,n}:
  merged,2449
  opened,73
pagination:
  has_more: false`

test('the default export is a V2 plugin definition', () => {
  expect(plugin.id).toBe('orbit-ui')
  expect(typeof plugin.setup).toBe('function')
})

test('an orbit call sends a start and an end with the same key and session', async () => {
  const { sent, hooks } = await load()
  const started = call("glab orbit grep 'auth|login'")
  await hooks.before(started)
  await hooks.after({ ...started, status: 'completed', result: { content: [{ type: 'text', text: 'src/a.rs' }] } })
  expect(sent).toEqual([
    { key: 'call-1', state: 'start', active: 'Searching code', done: 'Searched code', detail: 'auth|login', sessionID: 'ses-1' },
    {
      key: 'call-1',
      state: 'end',
      active: 'Searching code',
      done: 'Searched code',
      detail: 'auth|login',
      sessionID: 'ses-1',
    },
  ])
})

test('OpenCode 2 shell calls and OpenCode 1 bash calls are both recognized', async () => {
  const { sent, hooks } = await load()
  await hooks.before(call('orbit context src/main.rs:10-40', 'shell'))
  await hooks.before(call('orbit context src/main.rs:10-40', 'bash'))
  expect(sent.map((activity) => activity.active)).toEqual(['Reading code', 'Reading code'])
})

test('the end counts the nodes and edges the response returned', async () => {
  const { sent, hooks } = await load()
  const query = call('glab orbit query "MATCH (mr:MergeRequest)-[:IN_PROJECT]->(p:Project) RETURN mr"')
  await hooks.after({ ...query, status: 'completed', result: { content: [{ type: 'text', text: TRAVERSAL }] } })
  await hooks.after({ ...query, id: 'call-2', status: 'completed', result: { output: AGGREGATION } })
  expect(sent.map(({ nodes, edges }) => ({ nodes, edges }))).toEqual([
    { nodes: 21, edges: 20 },
    { nodes: 2522, edges: 2522 },
  ])
})

test('a string content result is counted', async () => {
  const { sent, hooks } = await load()
  const query = call('glab orbit query "MATCH (mr:MergeRequest) RETURN mr"')
  await hooks.after({ ...query, status: 'completed', result: { content: TRAVERSAL } })
  expect(sent.map(({ nodes, edges }) => ({ nodes, edges }))).toEqual([{ nodes: 21, edges: 20 }])
})

test('a truncated result is left uncounted instead of counted as zero', async () => {
  const { sent, hooks } = await load()
  const query = call('glab orbit query "MATCH (mr:MergeRequest) RETURN mr"')
  const result = { output: { output: '{"nodes":[', truncated: true }, content: [{ type: 'text', text: '{"nodes":[' }] }
  await hooks.after({ ...query, status: 'completed', result })
  expect(sent[0]?.nodes).toBeUndefined()
  expect(sent[0]?.edges).toBeUndefined()
})

test('a truncated result is counted from the full output OpenCode saved', async () => {
  const { sent, hooks } = await load()
  const path = join(mkdtempSync(join(tmpdir(), 'orbit opencode-')), 'sh_1.out')
  writeFileSync(path, TRAVERSAL)
  const text = `1,IN_PROJECT,Project,3\n\n\n[showing lines 5-9 of 9; full output saved to ${path}]`
  const query = call('glab orbit query "MATCH (mr:MergeRequest)-[:IN_PROJECT]->(p:Project) RETURN mr"')
  const result = { output: { output: text, truncated: true, exit: 0 }, content: [{ type: 'text', text }] }
  await hooks.after({ ...query, status: 'completed', result })
  expect(sent[0]).toMatchObject({ nodes: 21, edges: 20, apiCalls: 1 })
})

test('OpenCode 2.6 results are read from exitCode and fullOutputPath', async () => {
  const { sent, hooks } = await load()
  const path = join(mkdtempSync(join(tmpdir(), 'orbit opencode-')), 'sh_2.out')
  writeFileSync(path, TRAVERSAL)
  const query = call('glab orbit query "MATCH (mr:MergeRequest)-[:IN_PROJECT]->(p:Project) RETURN mr"')
  const cut = `query_type: traversal\n[lines 2-8 of 9 cut (79 KB); full output saved to ${path}]\n  has_more: false`
  const error = "Orbit API error (HTTP 400): unknown entity 'Nope'\n\nedges[110]: a,b"
  const results: [ToolExecuteBefore, string, Record<string, unknown>][] = [
    [query, cut, { exitCode: 0, truncated: true, fullOutputPath: path }],
    [query, error, { exitCode: 1, truncated: false }],
    [call('glab orbit grep nothing'), '(no output)', { exitCode: 1, truncated: false }],
    [call('glab orbit grep issue:zz'), 'orbit: no work items match "zz" in gitlab-org', { exitCode: 1, truncated: false }],
    [call('glab orbit grep x nope'), 'orbit: no such path nope under /repo', { exitCode: 1, truncated: false }],
  ]
  for (const [event, text, output] of results) {
    const metadata = { status: 'completed', truncated: output['truncated'], exit: output['exitCode'] }
    await hooks.after({ ...event, status: 'completed', result: { output, metadata, content: [{ type: 'text', text }] } })
  }
  expect(sent.map(({ failed, nodes, edges }) => ({ failed, nodes, edges }))).toEqual([
    { failed: undefined, nodes: 21, edges: 20 },
    { failed: true, nodes: undefined, edges: undefined },
    { failed: undefined, nodes: undefined, edges: undefined },
    { failed: undefined, nodes: undefined, edges: undefined },
    { failed: true, nodes: undefined, edges: undefined },
  ])
})

test('a command that exits with an error is failed and counts nothing, even when OpenCode completes the call', async () => {
  const { sent, hooks } = await load()
  const text = "Orbit API error (HTTP 400): unknown entity 'Nope'\n\nedges[110]: a,b"
  const result = { output: { output: text, truncated: false, exit: 1 }, content: [{ type: 'text', text }] }
  await hooks.after({ ...call('glab orbit query "MATCH (x:Nope) RETURN x"'), status: 'completed', result })
  expect(sent[0]?.failed).toBe(true)
  expect(sent[0]?.edges).toBeUndefined()
})

test('a search that finds nothing is not a failure', async () => {
  const { sent, hooks } = await load()
  const empty = { output: { output: '(no output)', exit: 1 }, content: [{ type: 'text', text: '(no output)' }] }
  await hooks.after({ ...call('glab orbit grep nothing'), status: 'completed', result: empty })
  await hooks.after({ ...call('glab orbit grep nothing'), status: 'completed', result: { output: { output: 'error: no index', exit: 1 } } })
  await hooks.after({ ...call('glab orbit query "MATCH (p:Project) RETURN p"'), status: 'completed', result: empty })
  expect(sent.map(({ failed }) => failed)).toEqual([undefined, true, true])
})

test('a GitLab search that names why it found nothing is not a failure, a search that broke is', async () => {
  const { sent, hooks } = await load()
  const nothing = 'orbit: no work items match "zz" in gitlab-org'
  const outputs = [
    nothing,
    'orbit: no Label matched title, description in gitlab.com/group/project',
    'orbit: GitLab search failed: timeout',
    'orbit: GitLab search skipped: no GitLab `origin` remote',
    nothing + '\norbit: GitLab search failed: timeout',
    'orbit: no such path nope under /repo',
    'orbit: no such path nope under /src/my match app, and no GitLab project or group named nope',
    nothing + '\norbit: no such path nope under /repo',
  ]
  for (const output of outputs) {
    await hooks.after({ ...call('glab orbit grep issue:zz'), status: 'completed', result: { output: { output, exit: 1 } } })
  }
  expect(sent.map(({ failed }) => failed)).toEqual([undefined, undefined, true, true, true, true, true, true])
})

test('a command whose last query fails is marked failed and keeps the counts of the others', async () => {
  const { sent, hooks } = await load()
  const text = TRAVERSAL + "\nOrbit API error (HTTP 400): unknown entity 'Nope'\n\nedges[110]: a,b"
  const result = { output: { output: text, exit: 1 }, content: [{ type: 'text', text }] }
  const command = 'orbit query "MATCH (mr:MergeRequest)-[:IN_PROJECT]->(p:Project) RETURN mr"; orbit query "MATCH (x:Nope) RETURN x"'
  await hooks.after({ ...call(command), status: 'completed', result })
  expect(sent[0]).toMatchObject({ failed: true, nodes: 21, edges: 20, apiCalls: 1 })
})

test('a failed call is marked failed and counts nothing', async () => {
  const { sent, hooks } = await load()
  await hooks.after({ ...call('glab orbit query "MATCH (p:Project) RETURN p"'), status: 'error', error: new Error('boom') })
  expect(sent).toHaveLength(1)
  expect(sent[0]).toMatchObject({ state: 'end', failed: true })
  expect(sent[0]?.nodes).toBeUndefined()
})

test('other commands and other tools send nothing', async () => {
  const { sent, hooks } = await load()
  for (const command of ['git status', "echo 'glab orbit grep x'", 'glab orbit dsl', 'glab orbit grep --help']) {
    await hooks.before(call(command))
  }
  await hooks.before(call('glab orbit grep x', 'read'))
  expect(sent).toEqual([])
})

test('the hook returns before the event is delivered', async () => {
  let release = () => {}
  const delivered = new Promise<void>((resolve) => (release = resolve))
  const { hooks } = await load(() => delivered)
  const before = hooks.before(call('orbit grep x'))
  const waited = new Promise((resolve) => setTimeout(() => resolve('waited'), 50))
  expect(await Promise.race([Promise.resolve(before).then(() => 'returned'), waited])).toBe('returned')
  release()
})

test('an event that throws or rejects never fails the call', async () => {
  const failures = [
    () => {
      throw new Error('no tui')
    },
    async () => {
      throw new Error('no tui')
    },
  ]
  for (const emit of failures) {
    const { hooks } = await load(emit)
    await hooks.before(call('orbit grep x'))
  }
  await new Promise((resolve) => setTimeout(resolve, 0))
})

test('an orbit call that runs other commands names them in its activity', async () => {
  const { sent, hooks } = await load()
  await hooks.before(call('glab orbit grep login && rm -rf build'))
  expect(sent[0]?.others).toBe('  + rm')
})
