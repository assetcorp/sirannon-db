import type { SQLiteConnection } from '../driver/types.js'
import { VERSION_NAMES_TABLE, VERSIONS_TABLE } from '../internal-tables.js'
import { assertSafeIdentifier } from './columns.js'
import { DELETE_ENTRY, hlcNodeSql, hlcTextSql, ROW_ENTRY } from './versions-table.js'

/**
 * Identifies the row that ends one range of the table.
 *
 * @internal
 */
export interface VersionPosition {
  tableId: number
  rowId: string
}

/**
 * Describes a range of the table, in key order.
 *
 * @internal
 */
export interface VersionRange {
  /** The row before the range. */
  after: VersionPosition
  /** The last row of the range. */
  through: VersionPosition
}

const IN_RANGE = `(version.table_id, version.row_id) > (?, ?) AND (version.table_id, version.row_id) <= (?, ?)`
const IN_MISSING_TABLE = `version.table_id NOT IN (
         SELECT versioned.id FROM ${VERSION_NAMES_TABLE} AS versioned
         JOIN main.sqlite_schema AS stored ON stored.type = 'table' AND stored.name = versioned.name COLLATE NOCASE
         WHERE versioned.kind = 'table'
       )`
const CAN_BE_OLDER = `(
           (entry.hlc > x'' AND entry.hlc <= version.hlc) OR typeof(entry.hlc) = 'text' OR typeof(version.hlc) = 'text'
         )`

const LOGGED_AT = `substr(change.hlc, 1, 12) || substr(change.hlc, 14, 4)`
const LOGGED_AT_IS_WHOLE = `substr(change.hlc, 13, 1) = '-'`
const ROW_OF_CHANGE = `versioned.kind = 'table' AND versioned.table_id = 0 AND versioned.name = change.table_name`

const DELETE_IS_RECORDED = `deleted.table_id = versioned.id AND deleted.row_id = change.row_id
         AND deleted.column_id = ${DELETE_ENTRY} AND ${hlcTextSql('deleted', hlcNodeSql('deleted'))} >= change.hlc`

/**
 * The SQL condition for a logged delete whose row holds a version from the time of the delete or before, or for which
 * the versions hold no delete under the row ID of the log. The log keeps the bytes of a binary key, while the versions
 * hold the text into which JavaScript turns them.
 *
 * @internal
 */
export const ROW_HOLDS_OLDER_VERSION = `(NOT EXISTS (
       SELECT 1 FROM ${VERSION_NAMES_TABLE} AS versioned CROSS JOIN ${VERSIONS_TABLE} AS deleted
       WHERE ${ROW_OF_CHANGE} AND ${DELETE_IS_RECORDED}
     ) OR EXISTS (
       SELECT 1 FROM ${VERSION_NAMES_TABLE} AS versioned CROSS JOIN ${VERSIONS_TABLE} AS entry
       WHERE ${ROW_OF_CHANGE} AND entry.table_id = versioned.id AND entry.row_id = change.row_id
         AND entry.column_id >= ${ROW_ENTRY}
         AND NOT (${LOGGED_AT_IS_WHOLE} AND typeof(entry.hlc) = 'blob' AND lower(hex(entry.hlc)) > ${LOGGED_AT})
     ))`

/**
 * Deletes every column version of each row whose delete is among the oldest changes in the log, where each of those
 * versions is from an earlier millisecond or counter than the delete. The entry with the version of the latest delete
 * stays, and a row without such an entry keeps every version.
 *
 * @param conn - The writer connection.
 * @param changesTable - The change log table, which has to be a safe identifier.
 * @param throughSeq - The highest sequence to consider.
 * @returns A promise that settles after the delete.
 * @internal
 */
export async function deleteVersionsBeforeLoggedDeletes(
  conn: SQLiteConnection,
  changesTable: string,
  throughSeq: bigint,
): Promise<void> {
  assertSafeIdentifier(changesTable)
  const stmt = await conn.prepare(
    `DELETE FROM ${VERSIONS_TABLE} WHERE column_id >= ${ROW_ENTRY} AND (table_id, row_id) IN (
       SELECT deleted.table_id, deleted.row_id FROM "${changesTable}" AS change
         CROSS JOIN ${VERSION_NAMES_TABLE} AS versioned CROSS JOIN ${VERSIONS_TABLE} AS deleted
       WHERE change.seq <= ? AND change.operation = 'DELETE' AND ${LOGGED_AT_IS_WHOLE} AND ${ROW_OF_CHANGE}
         AND ${DELETE_IS_RECORDED} AND NOT EXISTS (
           SELECT 1 FROM ${VERSIONS_TABLE} AS entry
           WHERE entry.table_id = deleted.table_id AND entry.row_id = deleted.row_id AND entry.column_id >= ${ROW_ENTRY}
             AND NOT (typeof(entry.hlc) = 'blob' AND lower(hex(entry.hlc)) < ${LOGGED_AT})
         )
     )`,
  )
  await stmt.run(throughSeq.toString())
}

/**
 * Returns the last row among the next entries in key order, so that a caller can go through the table in ranges of a
 * bounded size.
 *
 * @param conn - The connection to read through.
 * @param after - The row that ended the previous range.
 * @param entries - The most entries to include.
 * @returns The row that ends the range, or `null` when the table holds no row after `after`.
 * @internal
 */
export async function selectVersionRangeEnd(
  conn: SQLiteConnection,
  after: VersionPosition,
  entries: number,
): Promise<VersionPosition | null> {
  const stmt = await conn.prepare(
    `SELECT tableId, rowId FROM (
       SELECT table_id AS tableId, row_id AS rowId FROM ${VERSIONS_TABLE}
       WHERE (table_id, row_id) > (?, ?) ORDER BY table_id, row_id LIMIT ?
     ) ORDER BY tableId DESC, rowId DESC LIMIT 1`,
  )
  const row = await stmt.get<{ tableId: number | bigint; rowId: string }>(after.tableId, after.rowId, entries)
  return row === undefined ? null : { tableId: Number(row.tableId), rowId: row.rowId }
}

/**
 * Returns the nodes to which the versions of a range refer.
 *
 * @param conn - The connection to read through.
 * @param range - The rows to look through.
 * @returns The ID that the versions use for each node, which can be in the list twice.
 * @internal
 */
export async function selectVersionNodeIds(conn: SQLiteConnection, range: VersionRange): Promise<number[]> {
  const stmt = await conn.prepare(
    `SELECT DISTINCT version.hlc_node_id AS hlcNode, version.node_id AS node
     FROM ${VERSIONS_TABLE} AS version WHERE ${IN_RANGE}`,
  )
  const pairs = await stmt.all<{ hlcNode: number | bigint; node: number | bigint }>(...rangeValues(range))
  return pairs.flatMap(({ hlcNode, node }) => [Number(hlcNode), Number(node)])
}

/**
 * Returns the rows of a range that hold the version of a delete together with a version that can be older. The bytes of
 * two timestamps from different nodes can be equal, so the caller compares their text.
 *
 * @param conn - The connection to read through.
 * @param range - The rows to look through.
 * @returns The table and the ID of each row.
 * @internal
 */
export async function selectDeletedRowsWithVersions(
  conn: SQLiteConnection,
  range: VersionRange,
): Promise<{ tableName: string; rowId: string }[]> {
  const stmt = await conn.prepare(
    `SELECT versioned.name AS tableName, version.row_id AS rowId FROM ${VERSIONS_TABLE} AS version
       CROSS JOIN ${VERSION_NAMES_TABLE} AS versioned ON versioned.id = version.table_id
     WHERE ${IN_RANGE} AND version.column_id = ${DELETE_ENTRY} AND EXISTS (
       SELECT 1 FROM ${VERSIONS_TABLE} AS entry WHERE entry.table_id = version.table_id
         AND entry.row_id = version.row_id AND entry.column_id >= ${ROW_ENTRY}
         AND ${CAN_BE_OLDER}
     )`,
  )
  return stmt.all<{ tableName: string; rowId: string }>(...rangeValues(range))
}

/**
 * Returns the rows of one table for which {@link selectDeletedRowsWithVersions} looks.
 *
 * @param conn - The connection to read through.
 * @param tableId - The table's ID.
 * @returns The ID of each row.
 * @internal
 */
export async function selectDeletedRowIdsWithVersions(conn: SQLiteConnection, tableId: number): Promise<string[]> {
  const stmt = await conn.prepare(
    `SELECT version.row_id AS rowId FROM ${VERSIONS_TABLE} AS version
     WHERE version.table_id = ? AND version.column_id = ${DELETE_ENTRY} AND EXISTS (
       SELECT 1 FROM ${VERSIONS_TABLE} AS entry WHERE entry.table_id = version.table_id
         AND entry.row_id = version.row_id AND entry.column_id >= ${ROW_ENTRY}
         AND ${CAN_BE_OLDER}
     )`,
  )
  return (await stmt.all<{ rowId: string }>(tableId)).map(({ rowId }) => rowId)
}

/**
 * Returns whether a range holds an entry of a table that the database does not hold, stamped before a timestamp.
 *
 * @param conn - The connection to read through.
 * @param range - The rows to look through.
 * @param beforeHlc - The timestamp as text, or `null` for an entry with any timestamp.
 * @returns `true` when the range holds such an entry.
 * @internal
 */
export async function selectVersionOfMissingTableExists(
  conn: SQLiteConnection,
  range: VersionRange,
  beforeHlc: string | null,
): Promise<boolean> {
  const stmt = await conn.prepare(
    `SELECT 1 AS present FROM ${VERSIONS_TABLE} AS version WHERE ${inMissingTable(beforeHlc)} LIMIT 1`,
  )
  return (await stmt.get(...rangeValues(range), ...(beforeHlc === null ? [] : [beforeHlc]))) !== undefined
}

/**
 * Deletes the entries for which {@link selectVersionOfMissingTableExists} looks.
 *
 * @param conn - The writer connection.
 * @param range - The rows to look through.
 * @param beforeHlc - The timestamp as text, or `null` for an entry with any timestamp.
 * @returns A promise that settles once SQLite has deleted the entries.
 * @internal
 */
export async function deleteVersionsOfMissingTables(
  conn: SQLiteConnection,
  range: VersionRange,
  beforeHlc: string | null,
): Promise<void> {
  const stmt = await conn.prepare(`DELETE FROM ${VERSIONS_TABLE} AS version WHERE ${inMissingTable(beforeHlc)}`)
  await stmt.run(...rangeValues(range), ...(beforeHlc === null ? [] : [beforeHlc]))
}

function inMissingTable(beforeHlc: string | null): string {
  const stampedBefore = beforeHlc === null ? '' : ` AND ${hlcTextSql('version', hlcNodeSql('version'))} < ?`
  return `${IN_RANGE} AND ${IN_MISSING_TABLE}${stampedBefore}`
}

function rangeValues({ after, through }: VersionRange): unknown[] {
  return [after.tableId, after.rowId, through.tableId, through.rowId]
}
