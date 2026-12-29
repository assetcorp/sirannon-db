import { reserveTurn } from '../cdc/change-log-pacing.js'
import type { ConnectionPool } from '../connection-pool.js'
import type { SQLiteConnection } from '../driver/types.js'
import { CHANGES_TABLE, COLUMN_VERSIONS_TABLE, PAGE_COMMITS_TABLE } from '../internal-tables.js'
import type { PageMaintenance } from '../replication-engines.js'
import {
  deleteObsoleteColumnVersions,
  selectColumnVersionRangeEnd,
  selectMinChangeHlc,
  selectObsoleteColumnVersionExists,
  selectTableExists,
  type VersionedRow,
} from '../system-catalog/index.js'
import type { WriterLock } from '../writer-lock.js'
import { CompactionError } from './errors.js'

const FIRST_RANGE_ENTRIES = 1_024
const LARGEST_RANGE_ENTRIES = 32_768
const SMALLEST_RANGE_ENTRIES = 64
const SHORT_RANGE_MS = 5
const LONG_RANGE_MS = 20

/**
 * What {@link deleteVersionsOfDeletedRows} works through.
 *
 * @internal
 */
export interface DeletedRowVersionsDeps {
  pool: ConnectionPool
  writerLock: WriterLock
  /** Writes to the internal tables of a live group's primary, or `undefined` when no replication engine is registered. */
  maintenance?: PageMaintenance
  /** Returns `true` once the database starts to close. */
  closing: () => boolean
}

/**
 * Deletes the column versions that earlier writes left behind for deleted rows and dropped tables, so that the
 * compaction that follows leaves them out of the new file.
 *
 * Each transaction covers one range of the table, and writes commit between the transactions. A row whose delete is
 * no older than the oldest change in the log keeps its versions until the log loses that change. The file of a group
 * member at feature level 6 stays as it is while its engine is stopped, because only the primary writes to such a file.
 *
 * @param deps - The locks and connections of the database.
 * @throws A `CompactionError` with `COMPACTION_ABORTED` when the database starts to close, or the error of the write
 * that failed.
 * @internal
 */
export async function deleteVersionsOfDeletedRows(deps: DeletedRowVersionsDeps): Promise<void> {
  const { pool, writerLock, maintenance } = deps
  const read = <T>(work: (conn: SQLiteConnection) => Promise<T>): Promise<T> =>
    pool.readerCount > 0 ? pool.withReader(work) : writerLock.run(() => work(pool.acquireReader()))
  const write = (work: (tx: SQLiteConnection) => Promise<void>): Promise<void> =>
    maintenance ? maintenance(work) : writerLock.run(() => pool.acquireWriter().transaction(work))

  if (!(await read(conn => canDelete(conn, maintenance !== undefined)))) return
  let after: VersionedRow = { tableName: '', rowId: '' }
  let entries = FIRST_RANGE_ENTRIES
  let expectedMs = SHORT_RANGE_MS
  for (;;) {
    const turn = reserveTurn(expectedMs)
    let elapsedMs = 0
    let workingMs = 0
    try {
      await pause(turn.waitMs)
      if (deps.closing()) throw closedDuringCompaction()
      const startedAt = performance.now()
      const range = await read(conn => readRange(conn, after, entries))
      if (range === null) return
      workingMs = performance.now() - startedAt
      if (range.holdsObsoleteVersions) {
        await write(async tx => {
          const writingSince = performance.now()
          const oldestLoggedHlc = await selectOldestLoggedHlc(tx)
          await deleteObsoleteColumnVersions(tx, { after, through: range.through, oldestLoggedHlc })
          workingMs += performance.now() - writingSince
        })
      }
      elapsedMs = performance.now() - startedAt
      after = range.through
    } finally {
      turn.finished(elapsedMs)
    }
    expectedMs = elapsedMs
    if (workingMs > LONG_RANGE_MS) entries = Math.max(SMALLEST_RANGE_ENTRIES, Math.floor(entries / 2))
    else if (workingMs < SHORT_RANGE_MS) entries = Math.min(LARGEST_RANGE_ENTRIES, entries * 2)
  }
}

async function canDelete(conn: SQLiteConnection, live: boolean): Promise<boolean> {
  if (!(await selectTableExists(conn, COLUMN_VERSIONS_TABLE))) return false
  return live || !(await selectTableExists(conn, PAGE_COMMITS_TABLE))
}

async function readRange(
  conn: SQLiteConnection,
  after: VersionedRow,
  entries: number,
): Promise<{ through: VersionedRow; holdsObsoleteVersions: boolean } | null> {
  const through = await selectColumnVersionRangeEnd(conn, after, entries)
  if (through === null) return null
  const oldestLoggedHlc = await selectOldestLoggedHlc(conn)
  const holdsObsoleteVersions = await selectObsoleteColumnVersionExists(conn, { after, through, oldestLoggedHlc })
  return { through, holdsObsoleteVersions }
}

async function selectOldestLoggedHlc(conn: SQLiteConnection): Promise<string | null> {
  return (await selectTableExists(conn, CHANGES_TABLE)) ? selectMinChangeHlc(conn, CHANGES_TABLE) : null
}

function closedDuringCompaction(): CompactionError {
  return new CompactionError('The database closed while the compaction ran', 'COMPACTION_ABORTED')
}

function pause(delayMs: number): Promise<void> {
  return new Promise(resolve => {
    setTimeout(resolve, Math.max(0, delayMs))
  })
}
