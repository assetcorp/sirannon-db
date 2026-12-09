import type { SQLiteConnection } from '../driver/types.js'
import { escId } from '../sql-identifiers.js'
import { EncryptionError } from './errors.js'
import { readInteger, readSchemaVersion } from './key-change-copy.js'
import { freeRowidAlias, rowidIsPrimaryKey, storedColumnList, type TableColumn } from './key-change-rowids.js'

const SEQUENCE_TABLE = 'sqlite_sequence'
const TEXT_ENCODINGS = ['UTF-8', 'UTF-16le', 'UTF-16be'] as const

interface SchemaObject {
  type: string
  name: string
  tbl_name: string
  rootpage: unknown
  sql: string | null
}

type StoredSchemaObject = SchemaObject & { sql: string }

/**
 * The schema of the original, read before the snapshot, that a copy through SQL writes into the new file.
 *
 * @internal
 */
export interface SqlCopyPlan {
  readonly schemaVersion: bigint
  readonly objects: readonly SchemaObject[]
}

function quote(name: string): string {
  return `"${escId(name)}"`
}

function isStoredTable(object: SchemaObject): object is StoredSchemaObject {
  return object.type === 'table' && Number(object.rootpage) > 0 && object.name !== SEQUENCE_TABLE && object.sql !== null
}

function isIndex(object: SchemaObject): object is StoredSchemaObject {
  return object.type === 'index' && object.sql !== null
}

function isSchemaEntry(object: SchemaObject): object is StoredSchemaObject {
  if (object.sql === null) return false
  return (
    object.type === 'view' || object.type === 'trigger' || (object.type === 'table' && Number(object.rootpage) === 0)
  )
}

async function readEncoding(conn: SQLiteConnection): Promise<string> {
  const row = (await (await conn.prepare('PRAGMA main.encoding')).get()) as { encoding?: unknown } | undefined
  const encoding = TEXT_ENCODINGS.find(name => name === row?.encoding)
  if (encoding === undefined) {
    throw new EncryptionError('SQLite returned no known text encoding for the database', 'ENCRYPTION_CHANGE_ABORTED')
  }
  return encoding
}

async function writeSchema(
  openNewFile: () => Promise<SQLiteConnection>,
  write: (target: SQLiteConnection) => Promise<void>,
): Promise<void> {
  const target = await openNewFile()
  try {
    await target.permitSchemaWrites?.()
    await target.exec('PRAGMA foreign_keys = OFF')
    await target.exec('PRAGMA writable_schema = ON')
    await write(target)
    await target.exec('PRAGMA writable_schema = RESET')
  } finally {
    await target.close()
  }
}

/**
 * Reads the original's schema and creates every table that stores rows in the new file, as the first step of a copy
 * on a SQLite build without an export function. The snapshot connection reads the schema in a transaction of its own,
 * so the caller compares {@link SqlCopyPlan.schemaVersion} with the version of the snapshot that the copy reads.
 *
 * @param snapshot - The snapshot connection, with no transaction open and the new file not yet attached.
 * @param openNewFile - Opens a connection to the new file.
 * @returns The schema that the later steps write.
 * @internal
 */
export async function createTablesThroughSql(
  snapshot: SQLiteConnection,
  openNewFile: () => Promise<SQLiteConnection>,
): Promise<SqlCopyPlan> {
  await snapshot.exec('BEGIN')
  let plan: SqlCopyPlan
  let autoVacuum: bigint
  let pageSize: bigint
  let encoding: string
  try {
    const objects = (await (
      await snapshot.prepare('SELECT type, name, tbl_name, rootpage, sql FROM main.sqlite_schema ORDER BY rowid')
    ).all()) as SchemaObject[]
    plan = { schemaVersion: await readSchemaVersion(snapshot), objects }
    autoVacuum = await readInteger(snapshot, 'PRAGMA main.auto_vacuum')
    pageSize = await readInteger(snapshot, 'PRAGMA main.page_size')
    encoding = await readEncoding(snapshot)
  } finally {
    await snapshot.exec('COMMIT')
  }
  await writeSchema(openNewFile, async target => {
    await target.exec(`PRAGMA encoding = '${encoding}'`)
    await target.exec(`PRAGMA page_size = ${pageSize}`)
    await target.exec(`PRAGMA auto_vacuum = ${autoVacuum}`)
    await target.transaction(async conn => {
      for (const object of plan.objects) if (isStoredTable(object)) await conn.exec(object.sql)
    })
  })
  return plan
}

/**
 * Copies every row of the snapshot into the tables of the attached new file, each with the rowid that it holds in the
 * original, leaving SQLite's internal tables to the end of the copy.
 *
 * @param snapshot - The snapshot connection, with foreign keys off, inside the read transaction that pins the snapshot.
 * @param targetSchema - The schema under which the snapshot connection attaches the new file.
 * @internal
 */
export async function copyRowsThroughSql(snapshot: SQLiteConnection, targetSchema: string): Promise<void> {
  const tables = (await (
    await snapshot.prepare(
      "SELECT name, wr FROM pragma_table_list WHERE schema = ? AND type = 'table' AND name NOT LIKE 'sqlite\\_%' ESCAPE '\\'",
    )
  ).all(targetSchema)) as { name: string; wr: unknown }[]
  for (const { name, wr } of tables) {
    const columns = (await (
      await snapshot.prepare("SELECT name, pk, hidden FROM pragma_table_xinfo(?, 'main')")
    ).all(name)) as TableColumn[]
    const stored = storedColumnList(columns)
    const keepsRowid = Number(wr) === 0 && !(await rowidIsPrimaryKey(snapshot, name, columns))
    const list = keepsRowid ? `${freeRowidAlias(name, columns)}, ${stored}` : stored
    await snapshot.exec(`INSERT INTO ${targetSchema}.${quote(name)} (${list}) SELECT ${list} FROM main.${quote(name)}`)
  }
}

/**
 * Creates the original's indexes in the new file and writes its views, triggers, and virtual tables into the new
 * file's schema table as they stand in the original, as SQLite's `VACUUM` does, once the rows are in place.
 *
 * @param plan - The schema that {@link createTablesThroughSql} read.
 * @param openNewFile - Opens a connection to the new file.
 * @internal
 */
export async function finishSchemaThroughSql(
  plan: SqlCopyPlan,
  openNewFile: () => Promise<SQLiteConnection>,
): Promise<void> {
  await writeSchema(openNewFile, target =>
    target.transaction(async conn => {
      for (const object of plan.objects) if (isIndex(object)) await conn.exec(object.sql)
      const insert = await conn.prepare(
        'INSERT INTO main.sqlite_schema (type, name, tbl_name, rootpage, sql) VALUES (?, ?, ?, 0, ?)',
      )
      for (const object of plan.objects) {
        if (isSchemaEntry(object)) await insert.run(object.type, object.name, object.tbl_name, object.sql)
      }
    }),
  )
}
