import { isKeyword, type SqlToken, tokenizeSql } from '../live/sql-tokens.js'
import type { SchemaChange } from '../sync/schema-change.js'

const IF_NOT_EXISTS = ['if', 'not', 'exists']
const IF_EXISTS = ['if', 'exists']

/**
 * Returns the change that one statement makes to a table or an index in the `main` schema, for a statement that
 * SQLite executes on this node. A name can be a word or a quoted string, and semicolons can surround the statement.
 *
 * @param sql - The statement.
 * @returns The change, or `null` for every other statement, which includes one on a temporary object.
 * @internal
 */
export function tableChangeOf(sql: string): SchemaChange | null {
  const tokens = withoutOuterSemicolons(tokenizeSql(sql))
  if (tokens.some(isSemicolon)) return null
  if (isKeyword(tokens[0], 'create')) return createChange(tokens)
  if (isKeyword(tokens[0], 'drop')) return dropChange(tokens)
  if (isKeyword(tokens[0], 'alter') && isKeyword(tokens[1], 'table')) return alterChange(tokens)
  return null
}

function isPunctuation(token: SqlToken | undefined, value: string): boolean {
  return token?.kind === 'punct' && token.value === value
}

function isSemicolon(token: SqlToken): boolean {
  return isPunctuation(token, ';')
}

function withoutOuterSemicolons(tokens: SqlToken[]): SqlToken[] {
  let start = 0
  let end = tokens.length
  while (start < end && isSemicolon(tokens[start])) start++
  while (end > start && isSemicolon(tokens[end - 1])) end--
  return tokens.slice(start, end)
}

/**
 * Returns the identifier that a token spells, as a bare word or as a word in any of SQLite's quotes.
 *
 * @param token - The token, or `undefined` past the end of the statement.
 * @returns The identifier without its quotes, or `null` for every other token.
 * @internal
 */
export function identifierOf(token: SqlToken | undefined): string | null {
  if (token?.kind === 'word') return token.value
  if (token?.kind === 'string' && token.value.startsWith("'")) return token.value.slice(1, -1).replaceAll("''", "'")
  return null
}

function after(tokens: readonly SqlToken[], at: number, words: readonly string[]): number {
  return words.every((word, offset) => isKeyword(tokens[at + offset], word)) ? at + words.length : at
}

function nameInMain(tokens: readonly SqlToken[], at: number): { name: string; next: number } | null {
  const first = identifierOf(tokens[at])
  if (first === null) return null
  if (!isPunctuation(tokens[at + 1], '.')) return { name: first, next: at + 1 }
  const second = identifierOf(tokens[at + 2])
  return second === null || first.toLowerCase() !== 'main' ? null : { name: second, next: at + 3 }
}

function createChange(tokens: readonly SqlToken[]): SchemaChange | null {
  if (isKeyword(tokens[1], 'index') || (isKeyword(tokens[1], 'unique') && isKeyword(tokens[2], 'index'))) {
    return { kind: 'create-index' }
  }
  if (!isKeyword(tokens[1], 'table')) return null
  const table = nameInMain(tokens, after(tokens, 2, IF_NOT_EXISTS))
  return table && { kind: 'create-table', table: table.name }
}

function dropChange(tokens: readonly SqlToken[]): SchemaChange | null {
  if (isKeyword(tokens[1], 'index')) return { kind: 'drop-index' }
  if (!isKeyword(tokens[1], 'table')) return null
  const table = nameInMain(tokens, after(tokens, 2, IF_EXISTS))
  return table && { kind: 'drop-table', table: table.name }
}

function alterChange(tokens: readonly SqlToken[]): SchemaChange | null {
  const named = nameInMain(tokens, 2)
  if (named === null) return null
  const table = named.name
  const verb = tokens[named.next]
  const rest = tokens.slice(named.next + 1)
  if (isKeyword(verb, 'rename') && rest.length === 2 && isKeyword(rest[0], 'to')) {
    const to = identifierOf(rest[1])
    return to === null ? null : { kind: 'rename-table', table, to }
  }
  const columnWords = rest.length % 2 === 0 && isKeyword(rest[0], 'column') ? rest.slice(1) : rest
  const column = identifierOf(columnWords[0])
  if (isKeyword(verb, 'rename') && columnWords.length === 3 && isKeyword(columnWords[1], 'to')) {
    const to = identifierOf(columnWords[2])
    if (column !== null && to !== null) return { kind: 'rename-column', table, column, to }
  }
  if (isKeyword(verb, 'drop') && columnWords.length === 1 && column !== null) {
    return { kind: 'drop-column', table, column }
  }
  return { kind: 'add-column' }
}
