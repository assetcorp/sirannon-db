import type { SQLiteConnection, SQLiteStatement } from './driver/types.js'
import { ForbiddenSqlError } from './errors.js'
import { CDC_TRIGGER_PREFIX, CHANGES_TABLE } from './internal-tables.js'
import { guardedStatement } from './prepared-statements.js'
import { assertSqlAllowed } from './sql-guard.js'
import { LEADING_COMMENTS_PATTERN } from './sql-statement-start.js'
import { declaredKey } from './sync/row-identity.js'
import { selectCapturedTableNames } from './system-catalog/capture-triggers.js'

const VACUUM_STATEMENT_RE = new RegExp(`${LEADING_COMMENTS_PATTERN}vacuum\\b`, 'i')

/**
 * Fails a `VACUUM` while the change log records the rows of a watched table under the SQLite rowid, because `VACUUM`
 * can give those rows new rowids, and every other statement passes.
 *
 * @param conn - The connection that executes the statement.
 * @param sql - The statement, which can open with whitespace and comments.
 * @throws {@link ForbiddenSqlError} with the code `FORBIDDEN_SQL`, whose message states the first such table.
 * @internal
 */
export async function refuseRowidChangingVacuum(conn: SQLiteConnection, sql: string): Promise<void> {
  if (!VACUUM_STATEMENT_RE.test(sql)) return
  for (const table of await selectCapturedTableNames(conn, CDC_TRIGGER_PREFIX, CHANGES_TABLE)) {
    if ((await declaredKey(conn, table)).aliases.length === 0) continue
    throw new ForbiddenSqlError(
      `VACUUM is not permitted while the watched table ${table} has no primary key, because VACUUM can change the rowids that identify its rows in the change log: call compact() on the database, which frees the same space and keeps every rowid`,
    )
  }
}

/**
 * Returns the connection's prepared statement for `sql` once the statement passes the reserved identifier check and,
 * for a `VACUUM`, the rowid check of {@link refuseRowidChangingVacuum}.
 *
 * @param conn - The connection that owns the statement.
 * @param sql - The statement text that a caller supplied.
 * @returns The prepared statement once it is ready, and otherwise the promise that resolves to it.
 * @throws {@link ForbiddenSqlError} when either check refuses the statement.
 * @internal
 */
export function checkedStatement(conn: SQLiteConnection, sql: string): SQLiteStatement | Promise<SQLiteStatement> {
  if (!VACUUM_STATEMENT_RE.test(sql)) return guardedStatement(conn, sql)
  assertSqlAllowed(sql)
  return refuseRowidChangingVacuum(conn, sql).then(() => guardedStatement(conn, sql))
}
