import { splitMigrationScript } from '../cdc/migration-statements.js'
import type { SQLiteConnection } from '../driver/types.js'
import { MigrationError } from '../errors.js'
import { isKeyword, type SqlToken } from '../live/sql-tokens.js'
import type { ExpiryUnit } from '../system-catalog/expiry-rules-table.js'

const EXPIRE_ROWS_PRAGMA = 'sirannon_expire_rows'
const KEEP_ROWS_PRAGMA = 'sirannon_keep_rows'
const SIRANNON_PRAGMA_PREFIX = 'sirannon_'
const FOREIGN_KEYS_PRAGMA = 'foreign_keys'
const SIRANNON_PRAGMA_WORD_RE = /\bsirannon_\w/i
const PRAGMA_WORD_RE = /\bpragma\b/i
const EXPIRE_ROWS_VALUE_RE = /^\s*(\w+)\s*\(\s*(\w+)\s*,\s*(seconds|milliseconds)\s*\)\s*$/
const KEEP_ROWS_VALUE_RE = /^\s*(\w+)\s*$/

/**
 * Holds what one Sirannon pragma in a migration asks for: a rule to store, or the rule of a table to delete.
 *
 * @internal
 */
export type ExpiryPragma =
  | { readonly kind: 'expire'; readonly table: string; readonly column: string; readonly unit: ExpiryUnit }
  | { readonly kind: 'keep'; readonly table: string }

/**
 * Returns the lower-case name of the pragma that a statement sets or reads, without its schema.
 *
 * @param tokens - The statement's tokens.
 * @returns The name, or `null` when the statement is not a `PRAGMA` statement.
 * @internal
 */
export function pragmaStatementName(tokens: readonly SqlToken[]): string | null {
  if (!isKeyword(tokens[0], 'pragma')) return null
  const qualified = tokens[2]?.kind === 'punct' && tokens[2].value === '.'
  const name = tokens[qualified ? 3 : 1]
  return name?.kind === 'word' ? name.lower : null
}

/**
 * Returns whether a migration script can hold a Sirannon pragma, from a scan of its text.
 *
 * @param sql - The script.
 * @returns `false` when no word of the script begins with `sirannon_`.
 * @internal
 */
export function mayHoldSirannonPragma(sql: string): boolean {
  return SIRANNON_PRAGMA_WORD_RE.test(sql)
}

/**
 * Returns what a Sirannon pragma asks for, or the reason that its form breaks the pragma grammar.
 *
 * @param tokens - The statement's tokens.
 * @returns The pragma, a reason when the statement is a malformed Sirannon pragma, or `null` for every other statement.
 * @internal
 */
export function readExpiryPragma(tokens: readonly SqlToken[]): ExpiryPragma | string | null {
  const name = pragmaStatementName(tokens)
  if (name === null || !name.startsWith(SIRANNON_PRAGMA_PREFIX)) return null
  if (name !== EXPIRE_ROWS_PRAGMA && name !== KEEP_ROWS_PRAGMA) {
    return `the pragma ${name} is not one of Sirannon's pragmas, which are ${EXPIRE_ROWS_PRAGMA} and ${KEEP_ROWS_PRAGMA}`
  }
  const qualified = tokens[2]?.kind === 'punct' && tokens[2].value === '.'
  const at = qualified ? 4 : 2
  const value = tokens[at + 1]
  if (tokens[at]?.value !== '=' || value?.kind !== 'string' || !value.value.startsWith("'") || tokens.length > at + 2) {
    return `${name} takes one value in single quotes, as in PRAGMA ${name} = '${name === EXPIRE_ROWS_PRAGMA ? 'sessions(expires_at, milliseconds)' : 'sessions'}'`
  }
  const text = value.value.slice(1, -1).replaceAll("''", "'")
  if (name === KEEP_ROWS_PRAGMA) {
    const keep = KEEP_ROWS_VALUE_RE.exec(text)
    return keep === null ? `${name} takes a table name, as in '<table>'` : { kind: 'keep', table: keep[1] }
  }
  const expire = EXPIRE_ROWS_VALUE_RE.exec(text)
  if (expire === null) return `${name} takes '<table>(<column>, <unit>)', where the unit is seconds or milliseconds`
  return { kind: 'expire', table: expire[1], column: expire[2], unit: expire[3] as ExpiryUnit }
}

/**
 * Checks every `PRAGMA` statement of a migration's SQL before Sirannon applies any migration: each Sirannon pragma has
 * to follow the pragma grammar, and each other pragma has to appear in SQLite's `pragma_list`, because SQLite accepts
 * a misspelt pragma without an error. On a SQLite build without `pragma_list`, only `foreign_keys` passes.
 *
 * @param conn - A connection to the database, which reads `pragma_list`.
 * @param sql - The migration's `up` or `down` SQL.
 * @param version - The migration's version, which the error carries.
 * @returns A promise that settles once every pragma passes.
 * @throws {@link MigrationError} with the code `MIGRATION_VALIDATION_ERROR` for the first pragma that fails.
 * @internal
 */
export async function assertMigrationPragmas(conn: SQLiteConnection, sql: string, version: number): Promise<void> {
  if (!PRAGMA_WORD_RE.test(sql)) return
  let known: ReadonlySet<string> | null = null
  for (const { tokens } of splitMigrationScript(sql)) {
    const name = pragmaStatementName(tokens)
    if (name === null) continue
    if (name.startsWith(SIRANNON_PRAGMA_PREFIX)) {
      const read = readExpiryPragma(tokens)
      if (typeof read === 'string') {
        throw new MigrationError(
          `Migration ${version} holds an invalid pragma: ${read}`,
          version,
          'MIGRATION_VALIDATION_ERROR',
        )
      }
      continue
    }
    known ??= await knownPragmas(conn)
    if (!known.has(name)) {
      throw new MigrationError(
        `Migration ${version} sets the pragma ${name}, which SQLite does not know and would ignore without an error; check its spelling`,
        version,
        'MIGRATION_VALIDATION_ERROR',
      )
    }
  }
}

async function knownPragmas(conn: SQLiteConnection): Promise<ReadonlySet<string>> {
  try {
    const rows = (await (await conn.prepare('SELECT name AS name FROM pragma_pragma_list')).all()) as Array<{
      name: unknown
    }>
    if (rows.length > 0) return new Set(rows.map(row => String(row.name).toLowerCase()))
  } catch {}
  return new Set([FOREIGN_KEYS_PRAGMA])
}
