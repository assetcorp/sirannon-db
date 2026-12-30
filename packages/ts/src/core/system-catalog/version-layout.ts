import type { SQLiteConnection } from '../driver/types.js'
import {
  COLUMN_VERSIONS_TABLE,
  EARLIER_COLUMN_VERSIONS_TABLE,
  PAGE_COMMITS_TABLE,
  VERSION_NAMES_TABLE,
  VERSIONS_TABLE,
} from '../internal-tables.js'
import { trustedStatement } from '../prepared-statements.js'
import { type EarlierVersionsTable, ensureColumnVersionsTable } from './column-versions-table.js'
import { selectTableExists } from './sqlite-catalog.js'
import { ensureVersionNamesTable } from './version-names-table.js'
import { DELETE_ENTRY, ensureVersionsTable, hlcTextSql, ROW_ENTRY } from './versions-table.js'

/**
 * Says which tables hold the column versions of a database.
 *
 * @internal
 */
export interface VersionLayout {
  /** Whether the database holds the table of row versions. */
  readonly compact: boolean
  /** The table with one entry for each column, or `null` when the database holds none. */
  readonly earlier: EarlierVersionsTable | null
}

const TABLE_HAS_COLUMNS = '(SELECT 1 FROM pragma_table_xinfo(?) LIMIT 1) IS NOT NULL'
const LAYOUT = `CASE WHEN ${TABLE_HAS_COLUMNS}
       THEN CASE WHEN ${TABLE_HAS_COLUMNS} THEN 'converting' ELSE 'compact' END
       ELSE CASE WHEN ${TABLE_HAS_COLUMNS} THEN 'earlier' ELSE 'none' END END`

/**
 * Returns which tables hold the column versions.
 *
 * @param conn - The connection to read through.
 * @returns The layout, with neither table in a database that holds no versions.
 * @internal
 */
export async function selectVersionLayout(conn: SQLiteConnection): Promise<VersionLayout> {
  const stmt = await trustedStatement(conn, `SELECT ${LAYOUT} AS layout`)
  const row = await stmt.get<{ layout: 'compact' | 'converting' | 'earlier' | 'none' }>(
    VERSIONS_TABLE,
    EARLIER_COLUMN_VERSIONS_TABLE,
    COLUMN_VERSIONS_TABLE,
  )
  if (row?.layout === 'converting') return { compact: true, earlier: EARLIER_COLUMN_VERSIONS_TABLE }
  return { compact: row?.layout === 'compact', earlier: row?.layout === 'earlier' ? COLUMN_VERSIONS_TABLE : null }
}

/**
 * Creates the tables that hold the column versions in a database without them.
 *
 * A database with page replication starts with one entry for each column, because a group member can belong to a
 * release from before row versions. Every other database starts with row versions.
 *
 * @param conn - The writer connection.
 * @returns A promise that settles once the tables exist.
 * @internal
 */
export async function ensureVersionTables(conn: SQLiteConnection): Promise<void> {
  const { compact, earlier } = await selectVersionLayout(conn)
  if (compact) await conn.exec(createViewSql(earlier !== null))
  else if (earlier !== null) return
  else if (await selectTableExists(conn, PAGE_COMMITS_TABLE)) await ensureColumnVersionsTable(conn)
  else await ensureCompactVersions(conn)
}

/**
 * Creates the tables of row versions in a database without versions, together with the view that lists them with one
 * row for each column.
 *
 * @param conn - The writer connection.
 * @returns A promise that settles once the tables and the view exist.
 * @internal
 */
export async function ensureCompactVersions(conn: SQLiteConnection): Promise<void> {
  await ensureVersionNamesTable(conn)
  await ensureVersionsTable(conn)
  await conn.exec(createViewSql(false))
}

/**
 * Moves the table with one entry for each column out of the way and creates the tables of row versions, inside the
 * transaction that starts the conversion. A view under the earlier name lists the versions of every row, whichever
 * table holds them.
 *
 * @param conn - The writer connection, inside a transaction.
 * @returns A promise that settles once the tables and the view exist.
 * @internal
 */
export async function renameEarlierVersions(conn: SQLiteConnection): Promise<void> {
  await withoutSchemaChecks(conn, () =>
    conn.exec(`ALTER TABLE ${COLUMN_VERSIONS_TABLE} RENAME TO ${EARLIER_COLUMN_VERSIONS_TABLE}`),
  )
  await ensureVersionNamesTable(conn)
  await ensureVersionsTable(conn)
  await conn.exec(createViewSql(true))
}

/**
 * Drops the table with one entry for each column once the conversion has emptied it.
 *
 * @param conn - The writer connection, inside a transaction.
 * @returns A promise that settles once the view lists only the row versions.
 * @internal
 */
export async function dropEarlierVersions(conn: SQLiteConnection): Promise<void> {
  await conn.exec(`DROP VIEW IF EXISTS ${COLUMN_VERSIONS_TABLE}`)
  await conn.exec(`DROP TABLE IF EXISTS ${EARLIER_COLUMN_VERSIONS_TABLE}`)
  await conn.exec(createViewSql(false))
}

/**
 * Writes every version into the table with one entry for each column and drops the tables of row versions, so that a
 * release from before them can write to the file.
 *
 * @param conn - The writer connection, inside a transaction.
 * @returns A promise that settles once the earlier table holds every version.
 * @internal
 */
export async function restoreEarlierVersions(conn: SQLiteConnection): Promise<void> {
  const { compact, earlier } = await selectVersionLayout(conn)
  if (!compact) return
  await conn.exec(`DROP VIEW IF EXISTS ${COLUMN_VERSIONS_TABLE}`)
  await ensureColumnVersionsTable(conn)
  await conn.exec(
    `INSERT INTO ${COLUMN_VERSIONS_TABLE} (table_name, row_id, column_name, hlc, node_id) ${versionsSql(earlier !== null)}`,
  )
  for (const table of [VERSIONS_TABLE, VERSION_NAMES_TABLE, EARLIER_COLUMN_VERSIONS_TABLE]) {
    await conn.exec(`DROP TABLE IF EXISTS ${table}`)
  }
}

async function withoutSchemaChecks(conn: SQLiteConnection, work: () => Promise<void>): Promise<void> {
  const setting = await (await conn.prepare('PRAGMA legacy_alter_table')).get<{ legacy_alter_table: number | bigint }>()
  if (Number(setting?.legacy_alter_table ?? 0) === 1) return work()
  await conn.exec('PRAGMA legacy_alter_table = ON')
  try {
    await work()
  } finally {
    await conn.exec('PRAGMA legacy_alter_table = OFF')
  }
}

function createViewSql(converting: boolean): string {
  return `CREATE VIEW IF NOT EXISTS ${COLUMN_VERSIONS_TABLE} (table_name, row_id, column_name, hlc, node_id) AS ${versionsSql(converting)}`
}

function versionsSql(converting: boolean): string {
  const select = (column: string): string =>
    `SELECT versioned.name, version.row_id, ${column}, ${hlcTextSql('version', 'stamped.name')}, writer.name
     FROM ${VERSION_NAMES_TABLE} AS versioned
     CROSS JOIN ${VERSIONS_TABLE} AS version ON version.table_id = versioned.id`
  const names = `CROSS JOIN ${VERSION_NAMES_TABLE} AS stamped ON stamped.id = version.hlc_node_id
     CROSS JOIN ${VERSION_NAMES_TABLE} AS writer ON writer.id = version.node_id
     WHERE versioned.kind = 'table' AND versioned.table_id = 0`
  const deletes = `${select("''")} ${names} AND version.column_id = ${DELETE_ENTRY}`
  const separate = `${select('separate.name')}
     CROSS JOIN ${VERSION_NAMES_TABLE} AS separate ON separate.id = version.column_id
     ${names} AND version.column_id > ${ROW_ENTRY} AND version.hlc != x''`
  const shared = `${select('shared.name')}
     CROSS JOIN ${VERSION_NAMES_TABLE} AS shared ON shared.kind = 'column' AND shared.table_id = version.table_id
       AND shared.id <= version.last_column_id
     ${names} AND version.column_id = ${ROW_ENTRY} AND NOT EXISTS (
       SELECT 1 FROM ${VERSIONS_TABLE} AS entry WHERE entry.table_id = version.table_id
         AND entry.row_id = version.row_id AND entry.column_id = shared.id
     )`
  const earlier = `SELECT table_name, row_id, column_name, hlc, node_id FROM ${EARLIER_COLUMN_VERSIONS_TABLE}`
  return [deletes, separate, shared, ...(converting ? [earlier] : [])].join('\nUNION ALL\n')
}
