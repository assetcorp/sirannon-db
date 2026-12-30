import type { PagePosition } from '../driver/pages.js'
import type { SQLiteConnection } from '../driver/types.js'
import { CHANGES_TABLE, PAGE_COMMITS_TABLE } from '../internal-tables.js'
import { trustedStatement } from '../prepared-statements.js'

/**
 * Creates the history that a voter checks when another voter reports a commit.
 * @param conn - The writer that prepares the first snapshot.
 * @internal
 */
export async function ensurePageCommits(conn: SQLiteConnection): Promise<void> {
  await conn.exec(`CREATE TABLE IF NOT EXISTS "${PAGE_COMMITS_TABLE}" (id BLOB NOT NULL UNIQUE, seq INTEGER NOT NULL)`)
}

/**
 * Removes the page commit history of a database that joins no group with page replication.
 * @param conn - The writer's transaction.
 * @returns A promise that settles once SQLite has dropped the table or found none.
 * @internal
 */
export async function dropPageCommits(conn: SQLiteConnection): Promise<void> {
  await conn.exec(`DROP TABLE IF EXISTS "${PAGE_COMMITS_TABLE}"`)
}

/**
 * Records a commit even when it leaves the change log empty.
 * @param conn - The transaction that made the changes.
 * @param id - The new commit ID in hexadecimal.
 * @returns The highest sequence that SQLite has assigned to the change log.
 * @internal
 */
export async function insertPageCommit(conn: SQLiteConnection, id: string): Promise<bigint> {
  const statement = await trustedStatement(
    conn,
    `INSERT INTO "${PAGE_COMMITS_TABLE}" (id, seq)
    VALUES (unhex(?), max(coalesce((SELECT seq FROM sqlite_sequence WHERE name = '${CHANGES_TABLE}'), 0),
    coalesce((SELECT max(seq) FROM "${CHANGES_TABLE}"), 0))) RETURNING seq`,
  )
  const row = await statement.get<{ seq: number | bigint }>(id)
  if (!row) throw new Error('SQLite returned no commit sequence')
  return BigInt(row.seq)
}

/**
 * Finds a commit in the installed history.
 * @param conn - The connection that holds the database image.
 * @param id - The commit ID in hexadecimal. Omit it for the latest commit.
 * @returns The recorded ID and sequence, or null when the history lacks the commit.
 * @internal
 */
export async function selectPageCommit(conn: SQLiteConnection, id?: string): Promise<PagePosition | null> {
  const sql = `SELECT lower(hex(id)) AS commitId, seq FROM "${PAGE_COMMITS_TABLE}"`
  const statement = await trustedStatement(
    conn,
    sql + (id === undefined ? ' ORDER BY rowid DESC LIMIT 1' : ' WHERE id = unhex(?)'),
  )
  const row = await statement.get<{ commitId: string; seq: number | bigint }>(...(id === undefined ? [] : [id]))
  return row ? { commitId: row.commitId, sequence: BigInt(row.seq) } : null
}

/**
 * Counts the commits in the installed history through the index of their IDs, so that SQLite reads each page of that
 * index. A new commit has a random ID, so its entry can belong on any of those pages.
 * @param conn - The connection that holds the database image.
 * @returns The number of commits.
 * @internal
 */
export async function selectCountPageCommitIds(conn: SQLiteConnection): Promise<number> {
  const statement = await trustedStatement(
    conn,
    `SELECT count(*) AS commits FROM "${PAGE_COMMITS_TABLE}" WHERE id >= x''`,
  )
  return Number((await statement.get<{ commits: number | bigint }>())?.commits ?? 0)
}

/**
 * Finds where each listed commit is in the installed history, so that a trim can keep the commits around it.
 * @param conn - The primary's transaction.
 * @param ids - The commit IDs in hexadecimal.
 * @returns The row ID of each listed commit that the history holds, keyed by its ID.
 * @internal
 */
export async function selectPageCommitRowids(
  conn: SQLiteConnection,
  ids: readonly string[],
): Promise<Map<string, bigint>> {
  const statement = await trustedStatement(
    conn,
    `SELECT lower(hex(id)) AS commitId, rowid AS position FROM "${PAGE_COMMITS_TABLE}"
    WHERE id IN (${ids.map(() => 'unhex(?)').join(', ')})`,
  )
  const rows = await statement.all<{ commitId: string; position: number | bigint }>(...ids)
  return new Map(rows.map(row => [row.commitId, BigInt(row.position)]))
}

/**
 * Deletes the oldest commits in one stretch of the installed history.
 * @param conn - The primary's transaction.
 * @param from - The first row ID in the stretch.
 * @param before - The row ID after the stretch.
 * @param limit - The most commits to delete.
 * @returns The number of commits deleted.
 * @internal
 */
export async function deletePageCommits(
  conn: SQLiteConnection,
  from: bigint,
  before: bigint,
  limit: number,
): Promise<number> {
  const statement = await trustedStatement(
    conn,
    `DELETE FROM "${PAGE_COMMITS_TABLE}" WHERE rowid IN
    (SELECT rowid FROM "${PAGE_COMMITS_TABLE}" WHERE rowid >= ? AND rowid < ? ORDER BY rowid LIMIT ?)`,
  )
  const result = await statement.run(from, before, limit)
  return result.changes
}
