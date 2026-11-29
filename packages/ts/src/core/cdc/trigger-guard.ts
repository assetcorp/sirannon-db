import { TRIGGER_SILENCE_TABLE } from '../internal-tables.js'
import { isKeyword, type SqlToken, tokenizeSql } from '../live/sql-tokens.js'

const TRIGGER_GUARD_CONDITION = `NOT EXISTS (SELECT 1 FROM "${TRIGGER_SILENCE_TABLE}")`
const GUARD_JOIN = ' AND ('

/**
 * Locates the parts of a `CREATE TRIGGER` statement that the trigger guard reads and edits.
 *
 * @internal
 */
export interface TriggerLayout {
  readonly tokens: readonly SqlToken[]
  /** The index of the `ON` keyword that precedes the trigger's table. */
  readonly on: number
  /** The index of the trigger's `WHEN` keyword, or `-1` when the trigger has no condition. */
  readonly when: number
  /** The index of the `BEGIN` keyword that opens the trigger's body. */
  readonly begin: number
  /** The index of the `END` keyword that closes the trigger's body, which is the statement's last token. */
  readonly end: number
}

/**
 * Says whether a trigger may run while a node applies changes that another node made.
 *
 * `guarded` triggers write only to watched tables, whose rows reach every node as changes, so a node silences them
 * while it applies changes. `always` triggers write only to tables that nobody watches, such as a full-text index, so
 * every node runs them, because their rows never travel. `mixed` triggers write to both kinds, which no node can
 * apply correctly.
 *
 * @internal
 */
export type TriggerGuardDecision =
  | { readonly kind: 'guarded' }
  | { readonly kind: 'always' }
  | { readonly kind: 'mixed'; readonly watched: readonly string[]; readonly unwatched: readonly string[] }

/**
 * Returns the layout of a `CREATE TRIGGER` statement, or `null` when the statement has no `ON`, no `BEGIN`, or no
 * `END` that closes the body as the statement's last token.
 *
 * SQLite closes a trigger body at the first `END` that closes no `CASE`, so a statement that holds more after that
 * `END`, such as a second statement, has no layout.
 *
 * @param sql - The statement.
 * @returns The token positions of the trigger's clauses.
 * @internal
 */
export function triggerLayout(sql: string): TriggerLayout | null {
  const tokens = tokenizeSql(sql)
  const on = tokens.findIndex(token => token.depth === 0 && isKeyword(token, 'on'))
  if (on === -1) return null
  const begin = tokens.findIndex((token, at) => at > on && token.depth === 0 && isKeyword(token, 'begin'))
  if (begin === -1) return null
  const end = bodyEnd(tokens, begin)
  if (end !== tokens.length - 1) return null
  const when = tokens.findIndex((token, at) => at > on && at < begin && token.depth === 0 && isKeyword(token, 'when'))
  return { tokens, on, when, begin, end }
}

function bodyEnd(tokens: readonly SqlToken[], begin: number): number {
  let caseDepth = 0
  for (let at = begin + 1; at < tokens.length; at++) {
    if (isKeyword(tokens[at], 'case')) caseDepth++
    else if (isKeyword(tokens[at], 'end')) {
      if (caseDepth === 0) return at
      caseDepth--
    }
  }
  return -1
}

/**
 * Returns a `CREATE TRIGGER` statement with the condition that silences the trigger while its node applies changes,
 * combined with any condition that the statement already has. A statement that holds the guard already comes back
 * unchanged.
 *
 * @param sql - The statement, without the guard.
 * @returns The guarded statement, or `sql` itself when it has no trigger layout.
 * @internal
 */
export function guardedTriggerSql(sql: string): string {
  const layout = triggerLayout(sql)
  if (layout === null || guardOf(sql, layout) !== null) return sql
  const { tokens, when, begin } = layout
  if (when === -1) {
    const at = tokens[begin].start
    return `${sql.slice(0, at)}WHEN ${TRIGGER_GUARD_CONDITION} ${sql.slice(at)}`
  }
  const conditionStart = tokens[when + 1].start
  const conditionEnd = tokens[begin - 1].end
  return `${sql.slice(0, tokens[when].end)} ${TRIGGER_GUARD_CONDITION}${GUARD_JOIN}${sql.slice(conditionStart, conditionEnd)})${sql.slice(conditionEnd)}`
}

/**
 * Returns a `CREATE TRIGGER` statement without the guard that {@link guardedTriggerSql} adds, together with whether
 * the statement held it.
 *
 * @param sql - The statement as SQLite stores it or as a peer sent it.
 * @returns The statement as its author wrote it, apart from the spacing after `WHEN`, and `true` when it held the
 * guard.
 * @internal
 */
export function unguardedTriggerSql(sql: string): { sql: string; guarded: boolean } {
  const layout = triggerLayout(sql)
  if (layout === null) return { sql, guarded: false }
  const guard = guardOf(sql, layout)
  if (guard === null) return { sql, guarded: false }
  const { tokens, when } = layout
  if (guard.joinedConditionEnd === null) {
    return { sql: `${sql.slice(0, tokens[when].start)}${sql.slice(guard.end).replace(/^ /, '')}`, guarded: true }
  }
  const inner = sql.slice(guard.end + GUARD_JOIN.length, guard.joinedConditionEnd)
  return { sql: `${sql.slice(0, tokens[when].end)} ${inner}${sql.slice(guard.joinedConditionEnd + 1)}`, guarded: true }
}

function guardOf(sql: string, layout: TriggerLayout): { end: number; joinedConditionEnd: number | null } | null {
  const { tokens, when, begin } = layout
  if (when === -1) return null
  const start = tokens[when].end + 1
  if (sql[start - 1] !== ' ' || !sql.startsWith(TRIGGER_GUARD_CONDITION, start)) return null
  const end = start + TRIGGER_GUARD_CONDITION.length
  if (!sql.startsWith(GUARD_JOIN, end)) return { end, joinedConditionEnd: null }
  const opener = tokens.findIndex(token => token.start === end + GUARD_JOIN.length - 1)
  if (opener === -1) return null
  const closer = tokens.findIndex(
    (token, at) => at > opener && at < begin && token.kind === 'punct' && token.value === ')' && token.depth === 0,
  )
  if (closer === -1 || closer !== begin - 1) return null
  return { end, joinedConditionEnd: tokens[closer].start }
}

/**
 * Returns the tables that the statements in a trigger's body write to, in the order in which they first appear.
 *
 * @param layout - The trigger's layout.
 * @returns The names as the body writes them, or `null` when a body statement is not an `INSERT`, `REPLACE`,
 * `UPDATE`, `DELETE`, or `SELECT`, or its target cannot be found.
 * @internal
 */
export function triggerWriteTargets(layout: TriggerLayout): string[] | null {
  const { tokens, begin, end } = layout
  const targets: string[] = []
  let statement: SqlToken[] = []
  for (let at = begin + 1; at < end; at++) {
    const token = tokens[at]
    if (token.kind === 'punct' && token.value === ';' && token.depth === 0) {
      if (statement.length > 0) {
        const target = writeTargetOf(statement)
        if (target === undefined) return null
        if (target !== null && !targets.some(seen => seen.toLowerCase() === target.toLowerCase())) targets.push(target)
      }
      statement = []
      continue
    }
    statement.push(token)
  }
  if (statement.length > 0) return null
  return targets
}

function writeTargetOf(statement: readonly SqlToken[]): string | null | undefined {
  const first = statement[0]
  if (isKeyword(first, 'select')) return null
  let at: number
  if (isKeyword(first, 'insert') || isKeyword(first, 'replace')) {
    at = isKeyword(statement[1], 'or') ? 3 : 1
    if (!isKeyword(statement[at], 'into')) return undefined
    at++
  } else if (isKeyword(first, 'update')) {
    at = isKeyword(statement[1], 'or') ? 3 : 1
  } else if (isKeyword(first, 'delete')) {
    if (!isKeyword(statement[1], 'from')) return undefined
    at = 2
  } else {
    return undefined
  }
  const target = statement[at]
  if (target?.kind === 'word') return target.value
  if (target?.kind === 'string') return target.value.slice(1, -1).replaceAll("''", "'")
  return undefined
}

/**
 * Works out whether a trigger is guarded, runs on every node, or writes to both watched and unwatched tables.
 *
 * @param targets - The tables that the trigger writes to.
 * @param watched - The names of the watched tables, in lower case.
 * @returns The decision. A trigger that writes to no table, such as one that only raises an error, is guarded, so it
 * cannot refuse a change that its node applies.
 * @internal
 */
export function triggerGuardDecision(targets: readonly string[], watched: ReadonlySet<string>): TriggerGuardDecision {
  const watchedTargets = targets.filter(table => watched.has(table.toLowerCase()))
  const unwatchedTargets = targets.filter(table => !watched.has(table.toLowerCase()))
  if (unwatchedTargets.length === 0) return { kind: 'guarded' }
  if (watchedTargets.length === 0) return { kind: 'always' }
  return { kind: 'mixed', watched: watchedTargets, unwatched: unwatchedTargets }
}
