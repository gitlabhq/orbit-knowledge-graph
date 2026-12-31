import labels from './labels.ts'
import { isQuietFilter } from './quiet-filters.ts'
import { lex, PREFIX_WORDS, SUBSTITUTION, type Token } from './shell-lexer.ts'

export type Subcommand = { key: string; args: string[] }

const MAX_NAME_LENGTH = 40
const INVISIBLE = /[\p{Cc}\p{Cf}\u{FE00}-\u{FE0F}\u{E0100}-\u{E01EF}]/gu

export function clip(text: string, max: number): string {
  const flat = text.replace(INVISIBLE, '').replace(/\s+/g, ' ').trim()
  return flat.length > max ? flat.slice(0, max - 1) + '…' : flat
}

export function displayName(name: string): string {
  const text = clip(name, MAX_NAME_LENGTH)
  return /[,\s']/.test(text) ? `'${text.replaceAll("'", "\\'")}'` : text
}

type SimpleCommand = { piped: boolean; words: string[]; readsInput: boolean; writes: string[]; substitutes: boolean; stdin: string }

function emptyCommand(piped: boolean): SimpleCommand {
  return { piped, words: [], readsInput: false, writes: [], substitutes: false, stdin: '' }
}

function isEmpty(command: SimpleCommand): boolean {
  return !command.words.length && !command.writes.length && !command.substitutes
}

function redirectTarget(tokens: readonly Token[], from: number): { target?: string; end: number } {
  let at = from
  while (tokens[at]?.kind === 'substitution') at++
  const token = tokens[at]
  return token?.kind === 'word' ? { target: token.text, end: at } : { end: from - 1 }
}

const BARE_CAT = /^cat(?: -)?$/

function groupCommands(tokens: readonly Token[]): SimpleCommand[] {
  const commands: SimpleCommand[] = []
  let current = emptyCommand(false)
  for (let i = 0; i < tokens.length; i++) {
    const token = tokens[i]
    if (token?.kind === 'word') current.words.push(token.text)
    else if (token?.kind === 'substitution') current.substitutes = true
    else if (token?.kind === 'heredoc') current.stdin = token.body
    else if (token?.kind === 'redirect') {
      const { target, end } = redirectTarget(tokens, i + 1)
      if (token.operator === '<') {
        current.readsInput = true
        current.stdin = token.hereString ? (target ?? '') : ''
      } else if (target !== undefined) current.writes.push(target)
      current.substitutes ||= tokens.slice(i + 1, end + 1).some((skipped) => skipped.kind === 'substitution')
      i = end
    } else if (token?.kind === 'separator') {
      const previous = current
      if (!isEmpty(current)) commands.push(current)
      current = emptyCommand(token.pipe)
      if (token.pipe && BARE_CAT.test(previous.words.join(' '))) current.stdin = previous.stdin
    }
  }
  if (!isEmpty(current)) commands.push(current)
  return commands
}

export function simpleCommands(command: string): string[][] {
  return groupCommands(lex(command).tokens).map(({ piped, words }) => (piped ? ['|', ...words] : words))
}

const ASSIGNMENT = /^[A-Za-z_]\w*(?:\[[^\]]*\])?\+?=/
const ORBIT_SETTING = String.raw`(?:ORBIT|GLAB|GITLAB)_\w*`
const DURATION = String.raw`\d+(?:\.\d+)?[smhd]?`
const HARMLESS_PREFIX = new RegExp(
  String.raw`^(?:${ORBIT_SETTING}=[^\0]*\0)*(?:` +
    [
      String.raw`env\0(?:(?:(?:-u\0?|--unset[\0=])${ORBIT_SETTING}|${ORBIT_SETTING}=[^\0]*)\0)*`,
      String.raw`g?timeout\0(?:(?:-[ks]\0[^\0]+|--(?:kill-after|signal)=[^\0]+|--foreground|--preserve-status|-v|--verbose)\0)*${DURATION}\0`,
      String.raw`nohup\0`,
      String.raw`nice\0(?:-n\0?-?\d+\0)?`,
    ].join('|') +
    ')*',
)
const PRINTS_ARGUMENTS = new Set(['echo', 'printf', 'grep', 'rg'])
const OPTION_VALUE = /^[\d{}%@]+$/

type OrbitCommand = { words: string[]; prefix: string[] }

function afterHarmlessPrefix(words: readonly string[]): number {
  const [prefix = ''] = words.map((word) => word + '\0').join('').match(HARMLESS_PREFIX) ?? []
  return prefix.split('\0').length - 1
}

function orbitArguments(words: readonly string[], from: number): string[] {
  let i = from
  while (words[i]?.startsWith('-')) i++
  return words.slice(i)
}

function isKnownSubcommand(key: string): boolean {
  return Object.hasOwn(labels.commands, key)
}

function programName(word = ''): string {
  return word.slice(word.lastIndexOf('/') + 1)
}

function orbitCommand(words: readonly string[]): OrbitCommand | null {
  const start = afterHarmlessPrefix(words)
  if (programName(words[start]) === 'orbit') return { words: orbitArguments(words, start + 1), prefix: [] }
  const launcher = words.findIndex((word, at) => at >= start && programName(word) === 'glab' && words[at + 1] === 'orbit')
  if (launcher < 0) return null
  const orbit = { words: orbitArguments(words, launcher + 2), prefix: words.slice(start, launcher) }
  if (launcher === start) return orbit
  return !orbit.prefix.some((word) => PRINTS_ARGUMENTS.has(programName(word))) && subcommandOf(orbit.words, isKnownSubcommand) ? orbit : null
}

function prefixNames(words: readonly string[], prefix: readonly string[]): string[] {
  const assigned = prefix.filter((word) => ASSIGNMENT.test(word)).map((word) => word.slice(0, word.indexOf('=')) + '=…')
  const others = prefix.filter((word) => !ASSIGNMENT.test(word))
  const wrapper = others[0]?.startsWith('-') ? words.filter((word) => !ASSIGNMENT.test(word)).slice(0, 1) : []
  const named = others.filter((word) => !word.startsWith('-') && !OPTION_VALUE.test(word))
  return [...assigned, ...wrapper, ...named].map(displayName)
}

const LOOP_HEADERS = new Set(['for', 'select'])

function withoutKeywords(words: readonly string[]): string[] {
  let i = 0
  for (; i < words.length; i++) {
    const word = words[i] ?? ''
    if (word === 'case') return []
    if (LOOP_HEADERS.has(word)) {
      const body = words.findIndex((candidate, at) => at > i && (candidate === 'do' || candidate === '{'))
      return body < 0 ? [] : withoutKeywords(words.slice(body + 1))
    }
    if (word === 'function') i++
    else if (PREFIX_WORDS.has(word)) {
      if (word === 'time' && words[i + 1] === '-p') i++
    } else break
  }
  return words.slice(i)
}

function runnable(command: string): { runs: SimpleCommand[]; unparsed: boolean } {
  const { tokens, unparsed } = lex(command)
  const runs = groupCommands(tokens)
    .map((simple) => ({ ...simple, words: withoutKeywords(simple.words) }))
    .filter((run) => !isEmpty(run))
  return { runs, unparsed }
}

export type OrbitRun = { words: string[]; stdin: string }

export function orbitRuns(command: string): OrbitRun[] {
  return runnable(command).runs.flatMap(({ words, stdin }) => {
    const orbit = orbitCommand(words)
    return orbit ? [{ words: orbit.words, stdin }] : []
  })
}

export function orbitInvocations(command: string): string[][] {
  return orbitRuns(command).map(({ words }) => words)
}

const SHELL_WORDS = new Set(['cd', 'pushd', 'popd', 'true', ':', 'fi', 'done', 'esac', '}'])

function isQuiet(program: string, args: readonly string[], run: SimpleCommand): boolean {
  if (program.includes('/')) return false
  return SHELL_WORDS.has(program) || (run.piped && isQuietFilter(program, args, run.readsInput))
}

export function otherCommands(command: string, orbitExtras: readonly string[] = []): string[] {
  const { runs, unparsed } = runnable(command)
  const listed = new Map<string, string>()
  const writes = new Map<string, string>()
  if (unparsed) listed.set('unparsed', 'unparsed')
  for (const run of runs) {
    if (run.substitutes) listed.set('$(...)', '$(...)')
    for (const target of run.writes) writes.set(target, '> ' + displayName(target))
    const orbit = orbitCommand(run.words)
    if (orbit) {
      for (const name of prefixNames(run.words, orbit.prefix)) listed.set(name, name)
      continue
    }
    const at = run.words.findIndex((word) => !ASSIGNMENT.test(word))
    const program = run.words[at]
    if (program === undefined || SUBSTITUTION.test(program)) continue
    if (!isQuiet(program, run.words.slice(at + 1), run)) listed.set(program, displayName(program))
  }
  return [...listed.values(), ...orbitExtras, ...writes.values()]
}

export function runsOrbit(command: string): boolean {
  return orbitInvocations(command).length > 0
}

export function subcommandOf(words: readonly string[], known: (key: string) => boolean): Subcommand | null {
  const [sub, ...rest] = words
  if (sub === undefined) return null
  const nested = rest.findIndex((word) => known(sub + ' ' + word))
  if (nested >= 0) return { key: sub + ' ' + rest[nested], args: rest.slice(nested + 1) }
  return known(sub) ? { key: sub, args: rest } : null
}

export function isOrbitPrefix(command: string): boolean {
  const start = command.trimStart()
  return start === '' || ['glab orbit ', 'orbit '].some((launcher) => launcher.startsWith(start))
}
