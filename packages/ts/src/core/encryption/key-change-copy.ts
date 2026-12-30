import type { SQLiteConnection } from '../driver/types.js'
import { escId } from '../sql-identifiers.js'
import { EncryptionError } from './errors.js'
import { copyRowidsAfterSqlcipherExport } from './key-change-rowids.js'

/**
 * The schema name under which the snapshot connection attaches the new file of a key change.
 *
 * @internal
 */
export const KEY_CHANGE_SCHEMA = 'sirannon_key_change'

const ROWID_KEEPING_EXPORT = 'sirannon_export'
const SQLCIPHER_EXPORT = 'sqlcipher_export'
const PACED_EXPORT_ARGUMENTS = 2
const HEX_DIGITS = '0123456789abcdef'
const QUOTE = 0x27
const LOWER_X = 0x78

function rawKeyspec(key: Uint8Array): Uint8Array {
  const spec = new Uint8Array(key.length * 2 + 3)
  spec[0] = LOWER_X
  spec[1] = QUOTE
  for (let i = 0; i < key.length; i++) {
    spec[2 + i * 2] = HEX_DIGITS.charCodeAt(key[i] >> 4)
    spec[3 + i * 2] = HEX_DIGITS.charCodeAt(key[i] & 0x0f)
  }
  spec[spec.length - 1] = QUOTE
  return spec
}

async function attachUnderKey(
  conn: SQLiteConnection,
  path: string,
  schema: string,
  key: Uint8Array | undefined,
): Promise<void> {
  const spec = key === undefined ? '' : rawKeyspec(key)
  try {
    await (await conn.prepare(`ATTACH DATABASE ? AS ${schema} KEY ?`)).run(path, spec)
  } finally {
    if (spec instanceof Uint8Array) spec.fill(0)
  }
}

/**
 * Returns the integer in the first column of the first row that a statement reads.
 *
 * @param conn - The connection to read through.
 * @param sql - The statement.
 * @returns The integer.
 * @throws An `EncryptionError` with `ENCRYPTION_CHANGE_ABORTED` when the statement reads no integer.
 * @internal
 */
export async function readInteger(conn: SQLiteConnection, sql: string): Promise<bigint> {
  const row = (await (await conn.prepare(sql)).get()) as Record<string, unknown> | undefined
  const value = row === undefined ? undefined : Object.values(row)[0]
  if (typeof value === 'bigint') return value
  if (typeof value === 'number' && Number.isSafeInteger(value)) return BigInt(value)
  throw new EncryptionError(`SQLite returned no integer for '${sql}'`, 'ENCRYPTION_CHANGE_ABORTED')
}

/**
 * Returns the schema version of the main database on a connection, which SQLite raises on every schema change.
 *
 * @param conn - The connection.
 * @returns The schema version.
 * @internal
 */
export function readSchemaVersion(conn: SQLiteConnection): Promise<bigint> {
  return readInteger(conn, 'PRAGMA main.schema_version')
}

/**
 * Returns the size of the main database on a connection: its page count multiplied by its page size.
 *
 * @param conn - The connection.
 * @returns The size in bytes.
 * @internal
 */
export async function readDatabaseBytes(conn: SQLiteConnection): Promise<number> {
  return Number(await readInteger(conn, 'SELECT page_count * page_size FROM pragma_page_count(), pragma_page_size()'))
}

/**
 * Attaches the new file of a key change to the snapshot connection, under the target key or as plaintext, sets the
 * vacuum mode that the copy needs before SQLite writes any page of it, and turns foreign keys off so that no cascade
 * runs while the copy writes rows.
 *
 * @param snapshot - The snapshot connection.
 * @param newPath - The new file.
 * @param key - The target key, or `undefined` for a plaintext file.
 * @internal
 */
export async function attachNewFile(
  snapshot: SQLiteConnection,
  newPath: string,
  key: Uint8Array | undefined,
): Promise<void> {
  await attachUnderKey(snapshot, newPath, KEY_CHANGE_SCHEMA, key)
  const autoVacuum = await readInteger(snapshot, 'PRAGMA main.auto_vacuum')
  await snapshot.exec(`PRAGMA ${KEY_CHANGE_SCHEMA}.auto_vacuum = ${autoVacuum}`)
  await snapshot.exec('PRAGMA foreign_keys = OFF')
}

/**
 * The SQL functions that copy a database into an attached one under that database's key.
 *
 * @internal
 */
export type ExportFunction = typeof ROWID_KEEPING_EXPORT | typeof SQLCIPHER_EXPORT

/**
 * Returns the export function of the connection's SQLite build, preferring Sirannon's `sirannon_export`, which keeps
 * every rowid.
 *
 * @param conn - The connection.
 * @returns The function, or `null` for a build that has neither.
 * @internal
 */
export async function selectExportFunction(conn: SQLiteConnection): Promise<ExportFunction | null> {
  const row = (await (
    await conn.prepare(
      `SELECT name FROM pragma_function_list WHERE name IN ('${ROWID_KEEPING_EXPORT}', '${SQLCIPHER_EXPORT}') ORDER BY name = '${ROWID_KEEPING_EXPORT}' DESC LIMIT 1`,
    )
  ).get()) as { name?: unknown } | undefined
  if (row?.name === ROWID_KEEPING_EXPORT || row?.name === SQLCIPHER_EXPORT) return row.name
  return null
}

/**
 * Returns the error for a copy under a key on a SQLite build without an export function, which is the only way that
 * Sirannon writes a new file under a key.
 *
 * @returns An `EncryptionError` with `ENCRYPTION_UNSUPPORTED`.
 * @internal
 */
export function exportFunctionMissing(): EncryptionError {
  return new EncryptionError(
    'The SQLite build has no function that copies a database under another key',
    'ENCRYPTION_UNSUPPORTED',
  )
}

/**
 * Copies the snapshot that the connection's open read transaction holds into the attached new file through the
 * export function, with every rowid.
 *
 * @param snapshot - The snapshot connection, inside the read transaction that pins the snapshot.
 * @param exportFunction - The export function of the connection's SQLite build.
 * @param bytesPerSecond - The most bytes per second that `sirannon_export` writes to the new file, or `undefined` for
 * no limit.
 * @internal
 */
export async function exportSnapshot(
  snapshot: SQLiteConnection,
  exportFunction: ExportFunction,
  bytesPerSecond?: number,
): Promise<void> {
  const paced =
    bytesPerSecond !== undefined &&
    exportFunction === ROWID_KEEPING_EXPORT &&
    (await (
      await snapshot.prepare(
        `SELECT 1 FROM pragma_function_list WHERE name = '${ROWID_KEEPING_EXPORT}' AND narg = ${PACED_EXPORT_ARGUMENTS}`,
      )
    ).get()) !== undefined
  const sql = paced
    ? `SELECT ${exportFunction}('${KEY_CHANGE_SCHEMA}', ${bytesPerSecond})`
    : `SELECT ${exportFunction}('${KEY_CHANGE_SCHEMA}')`
  await (await snapshot.prepare(sql)).get()
  if (exportFunction === SQLCIPHER_EXPORT) await copyRowidsAfterSqlcipherExport(snapshot, KEY_CHANGE_SCHEMA)
}

/**
 * Copies the header values that a copy leaves out into the attached new file, and returns the number of rows that the
 * new file holds.
 *
 * @param snapshot - The snapshot connection, inside the read transaction that pins the snapshot.
 * @returns The number of rows in the new file's tables, leaving out virtual tables.
 * @internal
 */
export async function finishSnapshotCopy(snapshot: SQLiteConnection): Promise<number> {
  const tables = (await (
    await snapshot.prepare(
      `SELECT name FROM ${KEY_CHANGE_SCHEMA}.sqlite_schema WHERE type = 'table' AND sql NOT LIKE 'CREATE VIRTUAL%'`,
    )
  ).all()) as { name: string }[]
  let rowsCopied = 0n
  for (const { name } of tables) {
    rowsCopied += await readInteger(snapshot, `SELECT count(*) FROM ${KEY_CHANGE_SCHEMA}."${escId(name)}"`)
  }
  await copyHeaderValues(snapshot)
  return Number(rowsCopied)
}

/**
 * Copies the user version and the application identifier into the attached new file, because a copy leaves them out.
 *
 * @param snapshot - The snapshot connection, inside the read transaction that pins the snapshot.
 * @internal
 */
export async function copyHeaderValues(snapshot: SQLiteConnection): Promise<void> {
  const userVersion = await readInteger(snapshot, 'PRAGMA main.user_version')
  const applicationId = await readInteger(snapshot, 'PRAGMA main.application_id')
  await snapshot.exec(`PRAGMA ${KEY_CHANGE_SCHEMA}.user_version = ${userVersion}`)
  await snapshot.exec(`PRAGMA ${KEY_CHANGE_SCHEMA}.application_id = ${applicationId}`)
}

/**
 * Detaches the new file from the snapshot connection.
 *
 * @param snapshot - The snapshot connection, with no transaction open.
 * @internal
 */
export async function detachNewFile(snapshot: SQLiteConnection): Promise<void> {
  await snapshot.exec(`DETACH DATABASE ${KEY_CHANGE_SCHEMA}`)
}

/**
 * The schema name under which the connection to the new file attaches the original file of a key change.
 *
 * @internal
 */
export const ORIGINAL_SCHEMA = 'sirannon_key_change_original'

const UNCAPTURED_TABLES = ['sqlite_sequence', 'sqlite_stat1', 'sqlite_stat4'] as const

/**
 * Attaches the original file of a key change to the connection to the new file, under the key that the original
 * holds, or as plaintext.
 *
 * @param target - The connection to the new file.
 * @param path - The original file.
 * @param key - The original's key, or `undefined` for a plaintext original.
 * @internal
 */
export function attachOriginal(target: SQLiteConnection, path: string, key: Uint8Array | undefined): Promise<void> {
  return attachUnderKey(target, path, ORIGINAL_SCHEMA, key)
}

/**
 * Detaches the original file from the connection to the new file.
 *
 * @param target - The connection to the new file, with no transaction open.
 * @internal
 */
export async function detachOriginal(target: SQLiteConnection): Promise<void> {
  await target.exec(`DETACH DATABASE ${ORIGINAL_SCHEMA}`)
}

async function tableExists(conn: SQLiteConnection, schema: string, name: string): Promise<boolean> {
  const row = await (await conn.prepare(`SELECT 1 FROM ${schema}.sqlite_schema WHERE type = 'table' AND name = ?`)).get(
    name,
  )
  return row !== undefined
}

/**
 * Replaces the new file's autoincrement counters and planner statistics with the original's, which no change
 * capture records, because SQLite keeps them in tables without a primary key and allows no trigger on them.
 *
 * @param target - The connection to the new file, with the original attached and writes to it held.
 * @throws An `EncryptionError` with `ENCRYPTION_CHANGE_ABORTED` when one file holds such a table and the other does not.
 * @internal
 */
export async function copyUncapturedTables(target: SQLiteConnection): Promise<void> {
  for (const name of UNCAPTURED_TABLES) {
    const inOriginal = await tableExists(target, ORIGINAL_SCHEMA, name)
    const inNewFile = await tableExists(target, 'main', name)
    if (inOriginal !== inNewFile) {
      throw new EncryptionError(
        `The table ${name} exists in only one of the original and the new file`,
        'ENCRYPTION_CHANGE_ABORTED',
      )
    }
    if (!inOriginal) continue
    await target.exec(`DELETE FROM main.${name}; INSERT INTO main.${name} SELECT * FROM ${ORIGINAL_SCHEMA}.${name}`)
  }
}
