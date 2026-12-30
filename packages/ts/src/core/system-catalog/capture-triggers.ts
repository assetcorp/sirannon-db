import type { SQLiteConnection } from '../driver/types.js'
import { isKeyword, tokenizeSql } from '../live/sql-tokens.js'
import { trustedStatement } from '../prepared-statements.js'

/**
 * Holds the stored name of a table and the statement of the insert trigger that records its changes.
 *
 * @internal
 */
export interface CaptureTriggerRow {
  tbl_name: string
  sql: string
}

/**
 * Returns every table that carries an insert trigger named for it under `triggerPrefix`, whose stored statement writes
 * into `changesTable`.
 *
 * @param conn - The connection to read the schema through.
 * @param triggerPrefix - The name prefix of the change-capture triggers.
 * @param changesTable - The change log that the triggers write to.
 * @returns The stored name of each table with the statement of its trigger, in schema order.
 * @internal
 */
export async function selectCaptureTriggers(
  conn: SQLiteConnection,
  triggerPrefix: string,
  changesTable: string,
): Promise<CaptureTriggerRow[]> {
  const stmt = await trustedStatement(
    conn,
    "SELECT tbl_name AS tbl_name, sql AS sql FROM sqlite_master WHERE type = 'trigger' AND sql IS NOT NULL AND name = ? || tbl_name || '_insert'",
  )
  const rows = await stmt.all<CaptureTriggerRow>(triggerPrefix)
  return rows.filter(row => insertsInto(row.sql, changesTable))
}

/**
 * Returns the name of every table that {@link selectCaptureTriggers} returns.
 *
 * @param conn - The connection to read the schema through.
 * @param triggerPrefix - The name prefix of the change-capture triggers.
 * @param changesTable - The change log that the triggers write to.
 * @returns The stored table names, in schema order.
 * @internal
 */
export async function selectCapturedTableNames(
  conn: SQLiteConnection,
  triggerPrefix: string,
  changesTable: string,
): Promise<string[]> {
  return (await selectCaptureTriggers(conn, triggerPrefix, changesTable)).map(row => row.tbl_name)
}

function insertsInto(sql: string, table: string): boolean {
  const tokens = tokenizeSql(sql)
  return tokens.some((token, at) => {
    if (!isKeyword(token, 'insert') && !isKeyword(token, 'replace')) return false
    const into = isKeyword(tokens[at + 1], 'or') ? at + 3 : at + 1
    if (!isKeyword(tokens[into], 'into')) return false
    const target = tokens[into + 1]
    if (target?.kind === 'word') return target.lower === table.toLowerCase()
    return (
      target?.kind === 'string' && target.value.slice(1, -1).replaceAll("''", "'").toLowerCase() === table.toLowerCase()
    )
  })
}
