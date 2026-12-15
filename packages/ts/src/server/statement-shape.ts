import { isWordPart, isWordStart, namedParameterEnd, opensNamedParameter, skipQuoted } from '../core/sql-tokens.js'

const ROW_VERBS = new Set(['select', 'values', 'explain'])
const WRITE_VERBS = new Set(['insert', 'update', 'delete', 'replace'])
const MAIN_VERBS = new Set([...ROW_VERBS, ...WRITE_VERBS])

/**
 * What the start and the top level of a statement show about its result.
 *
 * @internal
 */
export interface StatementShape {
  /** `true` when the statement returns rows: a read, a `PRAGMA` read, or a write with `RETURNING`. */
  readonly producesRows: boolean
  /** `true` when the statement can change the database. */
  readonly writes: boolean
}

interface TopLevelWords {
  readonly words: string[]
  readonly assigns: boolean
}

function topLevelWords(sql: string): TopLevelWords {
  const words: string[] = []
  let assigns = false
  let depth = 0
  let i = 0
  while (i < sql.length) {
    const c = sql[i]
    if (c === '-' && sql[i + 1] === '-') {
      const end = sql.indexOf('\n', i)
      i = end === -1 ? sql.length : end + 1
    } else if (c === '/' && sql[i + 1] === '*') {
      const end = sql.indexOf('*/', i + 2)
      i = end === -1 ? sql.length : end + 2
    } else if (c === "'" || c === '"' || c === '`') {
      i = skipQuoted(sql, i, c)
    } else if (c === '[') {
      const end = sql.indexOf(']', i + 1)
      i = end === -1 ? sql.length : end + 1
    } else if (opensNamedParameter(c)) {
      i = Math.max(i + 1, namedParameterEnd(sql, i))
    } else if (c === '(') {
      depth++
      i++
    } else if (c === ')') {
      depth = Math.max(0, depth - 1)
      i++
    } else if (c === ';' && depth === 0) {
      break
    } else if (isWordStart(c)) {
      let end = i + 1
      while (end < sql.length && isWordPart(sql[end])) end++
      if (depth === 0) words.push(sql.slice(i, end).toLowerCase())
      i = end
    } else {
      if (c === '=' && depth === 0) assigns = true
      i++
    }
  }
  return { words, assigns }
}

/**
 * Returns whether a statement produces rows and whether it can write, from its first keyword and its top-level words.
 *
 * A `WITH` statement takes the shape of the statement that follows its common table expressions, and a `PRAGMA`
 * produces rows unless it assigns a value.
 *
 * @param sql - The statement, which can open with whitespace and comments.
 * @returns The shape of the statement.
 * @internal
 */
export function statementShape(sql: string): StatementShape {
  const { words, assigns } = topLevelWords(sql)
  const [verb] = words
  if (verb === 'pragma') return { producesRows: !assigns, writes: assigns }
  const mainVerb = verb === 'with' ? words.find(word => MAIN_VERBS.has(word)) : verb
  if (mainVerb !== undefined && ROW_VERBS.has(mainVerb)) return { producesRows: true, writes: false }
  if (mainVerb !== undefined && WRITE_VERBS.has(mainVerb))
    return { producesRows: words.includes('returning'), writes: true }
  return { producesRows: false, writes: true }
}
