import { reserveTurn } from '../cdc/change-log-pacing.js'
import type { ConnectionPool } from '../connection-pool.js'
import type { SQLiteConnection } from '../driver/types.js'
import { CHANGES_TABLE, PAGE_COMMITS_TABLE } from '../internal-tables.js'
import type { PageMaintenance } from '../replication-engines.js'
import { CompactColumnVersions } from '../sync/column-versions/compact-column-versions.js'
import { ConversionBatches } from '../sync/column-versions/conversion.js'
import {
  deleteObsoleteColumnVersions,
  deleteRetiredVersionNodes,
  selectColumnVersionRangeEnd,
  selectDeletedRowsWithVersions,
  selectMinChangeHlc,
  selectObsoleteColumnVersionExists,
  selectTableExists,
  selectVersionLayout,
  selectVersionNodeIds,
  selectVersionNodes,
  selectVersionOfMissingTableExists,
  selectVersionRangeEnd,
  updateRetiredVersionNodes,
  type VersionedRow,
  type VersionPosition,
  type VersionRange,
} from '../system-catalog/index.js'
import type { WriterLock } from '../writer-lock.js'
import { CompactionError } from './errors.js'

const FIRST_RANGE_ENTRIES = 1_024
const LARGEST_RANGE_ENTRIES = 32_768
const SMALLEST_RANGE_ENTRIES = 64
const SHORT_RANGE_MS = 5
const NODES_PER_WRITE = 1_024
const LONG_RANGE_MS = 20

/**
 * What {@link shrinkColumnVersions} works through.
 *
 * @internal
 */
export interface ColumnVersionsDeps {
  pool: ConnectionPool
  writerLock: WriterLock
  /** Writes to the internal tables of a live group's primary, or `undefined` when no replication engine is registered. */
  maintenance?: PageMaintenance
  /** Whether this node can write one version for each row. */
  keepsRowVersions: boolean
  /** Returns `true` once the database starts to close. */
  closing: () => boolean
}

/**
 * Converts the column versions that an earlier release recorded, and deletes those that earlier writes left behind for
 * deleted rows and dropped tables, so that the compaction that follows leaves them out of the new file.
 *
 * Each transaction covers one range of the table, and writes commit between the transactions. A row whose delete is
 * no older than the oldest change in the log keeps its versions until the log loses that change. The file of a group
 * member at feature level 6 or higher stays as it is while its engine is stopped, because only the primary writes to
 * such a file.
 *
 * @param deps - The locks and connections of the database.
 * @throws A `CompactionError` with `COMPACTION_ABORTED` when the database starts to close, or the error of the write
 * that failed.
 * @internal
 */
export async function shrinkColumnVersions(deps: ColumnVersionsDeps): Promise<void> {
  const { pool, writerLock, maintenance } = deps
  const read = <T>(work: (conn: SQLiteConnection) => Promise<T>): Promise<T> =>
    pool.readerCount > 0 ? pool.withReader(work) : writerLock.run(() => work(pool.acquireReader()))
  const write = (work: (tx: SQLiteConnection) => Promise<void>): Promise<void> =>
    maintenance ? maintenance(work) : writerLock.run(() => pool.acquireWriter().transaction(work))

  if (!(await read(conn => canWrite(conn, maintenance !== undefined)))) return
  if (deps.keepsRowVersions) {
    const batches = new ConversionBatches()
    await inTurns(deps.closing, async () => {
      if ((await read(selectVersionLayout)).earlier === null) return false
      await write(async tx => void (await batches.convertNext(tx)))
      return true
    })
  }
  const { compact, earlier } = await read(selectVersionLayout)
  if (compact) await shrinkRowVersions(deps.closing, read, write)
  else if (earlier !== null) await shrinkRanges(deps.closing, FIRST_COLUMN_VERSION, columnVersionRanges(read, write))
}

type Read = <T>(work: (conn: SQLiteConnection) => Promise<T>) => Promise<T>
type Write = (work: (tx: SQLiteConnection) => Promise<void>) => Promise<void>

type ShrinkRange<Position> = (after: Position, entries: number) => Promise<Position | null>

const FIRST_ROW_VERSION: VersionPosition = { tableId: 0, rowId: '' }
const FIRST_COLUMN_VERSION: VersionedRow = { tableName: '', rowId: '' }

async function shrinkRowVersions(closing: () => boolean, read: Read, write: Write): Promise<void> {
  const unused = new Set(await read(selectVersionNodes))
  await shrinkRanges(closing, FIRST_ROW_VERSION, rowVersionRanges(read, write, unused))
  const retired = [...unused]
  await inBatches(closing, retired, nodes => write(tx => updateRetiredVersionNodes(tx, nodes)))
  if (retired.length === 0) return
  await shrinkRanges(closing, FIRST_ROW_VERSION, async (after, entries) => {
    const through = await read(conn => selectVersionRangeEnd(conn, after, entries))
    if (through !== null) await removeUsedNodes(read, { after, through }, unused)
    return through
  })
  await inBatches(closing, [...unused], nodes => write(tx => deleteRetiredVersionNodes(tx, nodes)))
}

async function removeUsedNodes(read: Read, range: VersionRange, unused: Set<number>): Promise<void> {
  if (unused.size === 0) return
  for (const node of await read(conn => selectVersionNodeIds(conn, range))) unused.delete(node)
}

async function inBatches(
  closing: () => boolean,
  nodes: readonly number[],
  change: (batch: readonly number[]) => Promise<void>,
): Promise<void> {
  for (let from = 0; from < nodes.length; from += NODES_PER_WRITE) {
    await inTurns(closing, async () => {
      await change(nodes.slice(from, from + NODES_PER_WRITE))
      return false
    })
  }
}

function rowVersionRanges(read: Read, write: Write, unusedNodes: Set<number>): ShrinkRange<VersionPosition> {
  return async (after, entries) => {
    const through = await read(conn => selectVersionRangeEnd(conn, after, entries))
    if (through === null) return null
    const range = { after, through }
    const holdsObsoleteVersions = await read(
      async conn =>
        (await selectDeletedRowsWithVersions(conn, range)).length > 0 ||
        (await selectVersionOfMissingTableExists(conn, range, await selectOldestLoggedHlc(conn))),
    )
    if (holdsObsoleteVersions) {
      await write(async tx =>
        new CompactColumnVersions(tx, null).deleteObsolete(range, await selectOldestLoggedHlc(tx)),
      )
    }
    await removeUsedNodes(read, range, unusedNodes)
    return through
  }
}

function columnVersionRanges(read: Read, write: Write): ShrinkRange<VersionedRow> {
  return async (after, entries) => {
    const through = await read(conn => selectColumnVersionRangeEnd(conn, after, entries))
    if (through === null) return null
    const holdsObsoleteVersions = await read(async conn =>
      selectObsoleteColumnVersionExists(conn, { after, through, oldestLoggedHlc: await selectOldestLoggedHlc(conn) }),
    )
    if (holdsObsoleteVersions) {
      await write(async tx =>
        deleteObsoleteColumnVersions(tx, { after, through, oldestLoggedHlc: await selectOldestLoggedHlc(tx) }),
      )
    }
    return through
  }
}

async function shrinkRanges<Position>(
  closing: () => boolean,
  first: Position,
  shrinkRange: ShrinkRange<Position>,
): Promise<void> {
  let after = first
  let entries = FIRST_RANGE_ENTRIES
  await inTurns(closing, async () => {
    const startedAt = performance.now()
    const through = await shrinkRange(after, entries)
    if (through === null) return false
    after = through
    const elapsedMs = performance.now() - startedAt
    if (elapsedMs > LONG_RANGE_MS) entries = Math.max(SMALLEST_RANGE_ENTRIES, Math.floor(entries / 2))
    else if (elapsedMs < SHORT_RANGE_MS) entries = Math.min(LARGEST_RANGE_ENTRIES, entries * 2)
    return true
  })
}

async function inTurns(closing: () => boolean, step: () => Promise<boolean>): Promise<void> {
  let expectedMs = SHORT_RANGE_MS
  for (let more = true; more; ) {
    const turn = reserveTurn(expectedMs)
    let elapsedMs = 0
    try {
      await pause(turn.waitMs)
      if (closing()) throw closedDuringCompaction()
      const startedAt = performance.now()
      more = await step()
      elapsedMs = performance.now() - startedAt
    } finally {
      turn.finished(elapsedMs)
    }
    expectedMs = elapsedMs
  }
}

async function canWrite(conn: SQLiteConnection, live: boolean): Promise<boolean> {
  return live || !(await selectTableExists(conn, PAGE_COMMITS_TABLE))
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
