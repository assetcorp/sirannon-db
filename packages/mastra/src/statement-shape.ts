import { scanSql } from './sql-scan.js'

export interface StatementShape {
  readonly returnsRows: boolean
  readonly writes: boolean
  readonly connectionTuning: boolean
}

const MAIN_VERBS = new Set(['select', 'values', 'insert', 'update', 'delete', 'replace'])
const READ_VERBS = new Set(['select', 'values', 'explain'])
const WRITE_VERBS = new Set(['insert', 'update', 'delete', 'replace'])
const CONNECTION_TUNING_PRAGMAS = new Set([
  'journal_mode',
  'synchronous',
  'busy_timeout',
  'cache_size',
  'mmap_size',
  'temp_store',
])

interface TopLevelTokens {
  readonly words: string[]
  readonly assigns: boolean
}

function topLevelTokens(sql: string): TopLevelTokens {
  const words: string[] = []
  let assigns = false
  scanSql(sql, token => {
    if (token.kind === 'parameter' || token.depth !== 0) return false
    if (token.kind === 'word') {
      words.push(token.text)
      return false
    }
    if (token.text === '=') assigns = true
    return token.text === ';'
  })
  return { words, assigns }
}

export function statementShape(sql: string): StatementShape {
  const { words, assigns } = topLevelTokens(sql)
  const [verb] = words
  if (verb === 'pragma') {
    const tuning = assigns && words.slice(1, 3).some(word => CONNECTION_TUNING_PRAGMAS.has(word))
    return { returnsRows: !assigns, writes: assigns, connectionTuning: tuning }
  }
  const mainVerb = verb === 'with' ? words.find(word => MAIN_VERBS.has(word)) : verb
  if (mainVerb !== undefined && READ_VERBS.has(mainVerb)) {
    return { returnsRows: true, writes: false, connectionTuning: false }
  }
  if (mainVerb !== undefined && WRITE_VERBS.has(mainVerb)) {
    return { returnsRows: words.includes('returning'), writes: true, connectionTuning: false }
  }
  return { returnsRows: false, writes: true, connectionTuning: false }
}
