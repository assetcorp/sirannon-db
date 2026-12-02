import { type TriggerLayout, triggerLayout, triggerWriteTargets } from '../cdc/trigger-guard.js'
import { isReservedIdentifier } from '../internal-tables.js'
import { isKeyword, type SqlToken, tokenizeSql } from '../live/sql-tokens.js'
import { validateDdlSafety } from './validators.js'

const DENIED_FUNCTION_WORDS = new Set([
  'load_extension',
  'attach',
  'randomblob',
  'zeroblob',
  'writefile',
  'readfile',
  'fts3_tokenizer',
])

/**
 * Describes one schema change that a replica can replay, with the names that the replica needs to keep change capture
 * and the per-column versions in step with it.
 *
 * @internal
 */
export type SchemaChange =
  | { readonly kind: 'create-table'; readonly table: string }
  | { readonly kind: 'add-column' | 'create-index' | 'drop-index' }
  | { readonly kind: 'drop-table'; readonly table: string }
  | { readonly kind: 'rename-table'; readonly table: string; readonly to: string }
  | { readonly kind: 'rename-column'; readonly table: string; readonly column: string; readonly to: string }
  | { readonly kind: 'drop-column'; readonly table: string; readonly column: string }
  | {
      readonly kind: 'create-trigger'
      readonly name: string
      readonly layout: TriggerLayout
      readonly writes: string[]
    }
  | { readonly kind: 'drop-trigger' | 'create-view' | 'drop-view'; readonly name: string }

/**
 * Holds the outcome of {@link checkSchemaChange}: the change that the statement makes, or the reason that replicas
 * cannot replay it.
 *
 * @internal
 */
export type SchemaChangeCheck = { readonly change: SchemaChange } | { readonly refusal: string }

interface NamedAt {
  name: string
  schema: string | null
  next: number
}

/**
 * Returns the schema change that one statement makes, when replicas can replay it, or the reason that they cannot.
 *
 * Replicas replay `CREATE TABLE`, `DROP TABLE`, `ALTER TABLE` with `ADD COLUMN`, `RENAME TO`, `RENAME COLUMN`, or
 * `DROP COLUMN`, `CREATE INDEX`, `CREATE UNIQUE INDEX`, `DROP INDEX`, `CREATE TRIGGER`, `DROP TRIGGER`,
 * `CREATE VIEW`, and `DROP VIEW`, all in the `main` schema. The check refuses a temporary object, a name in another
 * schema, a semicolon outside a trigger body, `CREATE TABLE ... AS SELECT`, extension loading, the file and blob
 * functions, and every reserved `_sirannon` or `sqlite_` name in a trigger, a view, or a renamed table.
 *
 * @param sql - The statement, without leading whitespace or comments.
 * @returns The change, or the refusal.
 * @internal
 */
export function checkSchemaChange(sql: string): SchemaChangeCheck {
  const tokens = tokenizeSql(sql)
  const denied = tokens.find(token => token.kind === 'word' && DENIED_FUNCTION_WORDS.has(token.lower))
  if (denied !== undefined) return { refusal: `it names ${denied.value}, which replicas never run` }
  if (isKeyword(tokens[0], 'create') && (isKeyword(tokens[1], 'temp') || isKeyword(tokens[1], 'temporary'))) {
    return { refusal: 'it creates a temporary object, which exists only on the connection that creates it' }
  }
  if (isKeyword(tokens[0], 'create') && isKeyword(tokens[1], 'trigger')) return checkCreateTrigger(sql, tokens)
  if (tokens.some(token => token.kind === 'punct' && token.value === ';')) {
    return { refusal: 'it holds a semicolon outside a trigger body, so it can hold a second statement' }
  }
  if (isKeyword(tokens[0], 'create') && isKeyword(tokens[1], 'view')) return checkCreateView(tokens)
  if (isKeyword(tokens[0], 'drop')) return checkDrop(sql, tokens)
  if (isKeyword(tokens[0], 'alter') && isKeyword(tokens[1], 'table')) return checkAlterTable(sql, tokens)
  return checkTableOrIndex(sql, tokens)
}

function nameAt(tokens: readonly SqlToken[], at: number): NamedAt | null {
  const first = tokens[at]
  if (first === undefined || first.kind !== 'word') return null
  if (tokens[at + 1]?.kind === 'punct' && tokens[at + 1].value === '.') {
    const second = tokens[at + 2]
    if (second === undefined || second.kind !== 'word') return null
    return { name: second.value, schema: first.value, next: at + 3 }
  }
  return { name: first.value, schema: null, next: at + 1 }
}

function foreignSchemaRefusal(...names: readonly (NamedAt | null)[]): SchemaChangeCheck | null {
  for (const named of names) {
    if (named?.schema != null && named.schema.toLowerCase() !== 'main') {
      return { refusal: `it names the schema ${named.schema}, and replicas apply changes to main only` }
    }
  }
  return null
}

function afterIfClause(tokens: readonly SqlToken[], at: number, words: readonly string[]): number {
  return words.every((word, offset) => isKeyword(tokens[at + offset], word)) ? at + words.length : at
}

function reservedWord(tokens: readonly SqlToken[]): SqlToken | undefined {
  return tokens.find(token => token.kind === 'word' && isReservedIdentifier(token.value))
}

function checkCreateTrigger(sql: string, tokens: readonly SqlToken[]): SchemaChangeCheck {
  const named = nameAt(tokens, afterIfClause(tokens, 2, ['if', 'not', 'exists']))
  const layout = triggerLayout(sql)
  if (named === null || layout === null) {
    return { refusal: 'it is not a trigger with a name, an ON table, and a body between BEGIN and END' }
  }
  const foreign = foreignSchemaRefusal(named, nameAt(tokens, layout.on + 1))
  if (foreign !== null) return foreign
  const outside = tokens.findIndex(
    (token, at) => token.kind === 'punct' && token.value === ';' && (at < layout.begin || at > layout.end),
  )
  if (outside !== -1)
    return { refusal: 'it holds a semicolon outside the trigger body, so it can hold a second statement' }
  const reserved = reservedWord(tokens)
  if (reserved !== undefined) return { refusal: `it names ${reserved.value}, which Sirannon reserves` }
  const writes = triggerWriteTargets(layout)
  if (writes === null) {
    return { refusal: 'its body holds a statement other than INSERT, REPLACE, UPDATE, DELETE, and SELECT' }
  }
  return { change: { kind: 'create-trigger', name: named.name, layout, writes } }
}

function checkCreateView(tokens: readonly SqlToken[]): SchemaChangeCheck {
  const named = nameAt(tokens, afterIfClause(tokens, 2, ['if', 'not', 'exists']))
  if (named === null) return { refusal: 'it is not a view with a name' }
  const foreign = foreignSchemaRefusal(named)
  if (foreign !== null) return foreign
  const as = tokens.findIndex((token, at) => at >= named.next && token.depth === 0 && isKeyword(token, 'as'))
  const body = tokens[as + 1]
  if (as === -1 || !(isKeyword(body, 'select') || isKeyword(body, 'with') || isKeyword(body, 'values'))) {
    return { refusal: 'it is not a view defined AS a SELECT' }
  }
  const reserved = reservedWord(tokens)
  if (reserved !== undefined) return { refusal: `it names ${reserved.value}, which Sirannon reserves` }
  return { change: { kind: 'create-view', name: named.name } }
}

function checkDrop(sql: string, tokens: readonly SqlToken[]): SchemaChangeCheck {
  const object = tokens[1]
  const named = nameAt(tokens, afterIfClause(tokens, 2, ['if', 'exists']))
  if (named === null || named.next !== tokens.length) {
    return { refusal: 'it is not a DROP of one table, index, trigger, or view' }
  }
  const foreign = foreignSchemaRefusal(named)
  if (foreign !== null) return foreign
  if (isReservedIdentifier(named.name)) return { refusal: `it names ${named.name}, which Sirannon reserves` }
  if (isKeyword(object, 'trigger')) return { change: { kind: 'drop-trigger', name: named.name } }
  if (isKeyword(object, 'view')) return { change: { kind: 'drop-view', name: named.name } }
  if (isKeyword(object, 'table')) return { change: { kind: 'drop-table', table: named.name } }
  if (isKeyword(object, 'index') && validateDdlSafety(sql)) return { change: { kind: 'drop-index' } }
  return { refusal: 'it is not a DROP of one table, index, trigger, or view' }
}

function checkAlterTable(sql: string, tokens: readonly SqlToken[]): SchemaChangeCheck {
  const named = nameAt(tokens, 2)
  if (named === null) return { refusal: 'it is not an ALTER TABLE with a table name' }
  const foreign = foreignSchemaRefusal(named)
  if (foreign !== null) return foreign
  const table = named.name
  if (isReservedIdentifier(table)) return { refusal: `it names ${table}, which Sirannon reserves` }
  const verb = tokens[named.next]
  let at = named.next + 1
  if (isKeyword(verb, 'add')) {
    return validateDdlSafety(sql)
      ? { change: { kind: 'add-column' } }
      : { refusal: 'it adds a column without the COLUMN keyword or with a SELECT' }
  }
  if (isKeyword(verb, 'rename') && isKeyword(tokens[at], 'to')) {
    const to = nameAt(tokens, at + 1)
    if (to === null || to.schema !== null || to.next !== tokens.length) {
      return { refusal: 'it is not a RENAME TO one table name' }
    }
    if (isReservedIdentifier(to.name)) return { refusal: `it names ${to.name}, which Sirannon reserves` }
    return { change: { kind: 'rename-table', table, to: to.name } }
  }
  if (isKeyword(verb, 'rename')) {
    at = afterIfClause(tokens, at, ['column'])
    const column = tokens[at]
    const to = tokens[at + 2]
    if (
      column?.kind !== 'word' ||
      !isKeyword(tokens[at + 1], 'to') ||
      to?.kind !== 'word' ||
      at + 3 !== tokens.length
    ) {
      return { refusal: 'it is not a RENAME COLUMN of one column to one name' }
    }
    return { change: { kind: 'rename-column', table, column: column.value, to: to.value } }
  }
  if (isKeyword(verb, 'drop')) {
    at = afterIfClause(tokens, at, ['column'])
    const column = tokens[at]
    if (column?.kind !== 'word' || at + 1 !== tokens.length) return { refusal: 'it is not a DROP COLUMN of one column' }
    return { change: { kind: 'drop-column', table, column: column.value } }
  }
  return { refusal: 'it is an ALTER TABLE other than ADD COLUMN, RENAME TO, RENAME COLUMN, and DROP COLUMN' }
}

function checkTableOrIndex(sql: string, tokens: readonly SqlToken[]): SchemaChangeCheck {
  const columnsStart = tokens.findIndex(token => token.kind === 'punct' && token.value === '(')
  const head = columnsStart === -1 ? tokens : tokens.slice(0, columnsStart)
  const qualifier = head.findIndex((token, at) => token.kind === 'punct' && token.value === '.' && at > 0)
  if (qualifier !== -1 && head[qualifier - 1].lower !== 'main') {
    return { refusal: `it names the schema ${head[qualifier - 1].value}, and replicas apply changes to main only` }
  }
  if (!validateDdlSafety(sql)) {
    return { refusal: 'it is not a schema change that replicas replay, or it holds a SELECT or a reserved name' }
  }
  if (!isKeyword(tokens[1], 'table')) return { change: { kind: 'create-index' } }
  const named = nameAt(tokens, afterIfClause(tokens, 2, ['if', 'not', 'exists']))
  return named ? { change: { kind: 'create-table', table: named.name } } : { refusal: 'the table has no name' }
}
