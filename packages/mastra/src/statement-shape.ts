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

function isWordStart(code: number): boolean {
  return (code >= 65 && code <= 90) || (code >= 97 && code <= 122) || code === 95
}

function isWordPart(code: number): boolean {
  return isWordStart(code) || (code >= 48 && code <= 57) || code === 36
}

function closingIndex(sql: string, start: number, close: string): number {
  let index = start + 1
  while (index < sql.length) {
    if (sql[index] === close) {
      if (close !== ']' && sql[index + 1] === close) {
        index += 2
        continue
      }
      return index
    }
    index++
  }
  return sql.length
}

function topLevelTokens(sql: string): TopLevelTokens {
  const words: string[] = []
  let assigns = false
  let depth = 0
  let index = 0
  while (index < sql.length) {
    const char = sql[index]
    const code = sql.charCodeAt(index)
    if (char === '-' && sql[index + 1] === '-') {
      const end = sql.indexOf('\n', index)
      index = end === -1 ? sql.length : end + 1
    } else if (char === '/' && sql[index + 1] === '*') {
      const end = sql.indexOf('*/', index + 2)
      index = end === -1 ? sql.length : end + 2
    } else if (char === "'" || char === '"' || char === '`') {
      index = closingIndex(sql, index, char) + 1
    } else if (char === '[') {
      index = closingIndex(sql, index, ']') + 1
    } else if (char === '(') {
      depth++
      index++
    } else if (char === ')') {
      depth = Math.max(0, depth - 1)
      index++
    } else if (char === ';' && depth === 0) {
      break
    } else if (isWordStart(code)) {
      let end = index + 1
      while (end < sql.length && isWordPart(sql.charCodeAt(end))) end++
      if (depth === 0) words.push(sql.slice(index, end).toLowerCase())
      index = end
    } else {
      if (char === '=' && depth === 0) assigns = true
      index++
    }
  }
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
