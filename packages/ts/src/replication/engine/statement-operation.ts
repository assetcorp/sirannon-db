import { isKeyword, type SqlToken, tokenizeSql } from '../../core/live/sql-tokens.js'
import { SAFE_SQL_PREFIX_RE } from './constants.js'

function operationIndex(tokens: SqlToken[]): number {
  let at = 0
  while (tokens[at]?.kind === 'punct' && tokens[at].value === ';') at++
  if (!isKeyword(tokens[at], 'with')) return at
  at++
  if (isKeyword(tokens[at], 'recursive')) at++
  for (;;) {
    at++
    if (openGroup(tokens[at])) at = afterGroup(tokens, at)
    if (!isKeyword(tokens[at++], 'as')) return -1
    if (isKeyword(tokens[at], 'not')) at++
    if (isKeyword(tokens[at], 'materialized')) at++
    if (!openGroup(tokens[at])) return -1
    at = afterGroup(tokens, at)
    if (tokens[at]?.kind !== 'punct' || tokens[at].value !== ',') return at
    at++
  }
}

function openGroup(token?: SqlToken): boolean {
  return token?.kind === 'punct' && token.value === '('
}

function afterGroup(tokens: SqlToken[], at: number): number {
  for (at++; at < tokens.length; at++) {
    const token = tokens[at]
    if (token.kind === 'punct' && token.value === ')' && token.depth === 0) return at + 1
  }
  return at
}

/**
 * Checks the outer operation against the forwarding allowlist.
 *
 * @param sql - The forwarded statement.
 * @returns Whether the primary accepts its operation.
 * @internal
 */
export function allowsForwardedStatement(sql: string): boolean {
  if (SAFE_SQL_PREFIX_RE.test(sql)) return true
  const tokens = tokenizeSql(sql)
  const first = tokens.find(token => token.kind !== 'punct' || token.value !== ';')
  if (!isKeyword(first, 'with')) return false
  const op = tokens[operationIndex(tokens)]
  return op?.kind === 'word' && !op.quoted && ['insert', 'update', 'delete', 'select'].includes(op.lower)
}

/**
 * Finds the table or view that a data change targets.
 *
 * @param sql - The caller's statement.
 * @returns Its target in lower case, an empty string for an unreadable target, or null for another operation.
 * @internal
 */
export function writeTarget(sql: string): string | null {
  const tokens = tokenizeSql(sql)
  const at = operationIndex(tokens)
  const op = tokens[at]
  if (!op) return isKeyword(tokens[0], 'with') ? '' : null
  if (op.quoted || !['insert', 'update', 'replace', 'delete'].includes(op.lower)) return null
  let target = at + 1
  if (isKeyword(tokens[target], 'or')) target += 2
  if (op.lower !== 'update') target++
  if (tokens[target + 1]?.value === '.') target += 2
  const token = tokens[target]
  const identifier = token?.kind === 'string' ? token.value.slice(1, -1).replaceAll("''", "'") : token?.value
  return identifier?.replace(/[A-Z]/g, letter => letter.toLowerCase()) ?? ''
}
