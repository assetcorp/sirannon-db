import type { SQLiteConnection } from '../../core/driver/types.js'
import { CHANGES_TABLE, PAGE_COMMITS_TABLE, ROLLED_BACK_CHANGES_TABLE } from '../../core/internal-tables.js'
import { selectChangeTxIds, selectHistoryChangesBeforeSeq } from '../../core/system-catalog/changes-history.js'
import {
  selectMaxAssignedChangeSeq,
  selectMinChangeSeqSql,
  seqFromColumn,
} from '../../core/system-catalog/changes-table.js'
import {
  localRolledBackChangesPath,
  prepareUpsertLocalRolledBackChange,
} from '../../core/system-catalog/local-rolled-back-changes-table.js'
import { selectPageCommit } from '../../core/system-catalog/page-commits-table.js'
import {
  type RolledBackChangeRow,
  selectRolledBackChangeRows,
  selectUnsharedChanges,
  type UnsharedChanges,
} from '../../core/system-catalog/rolled-back-changes-table.js'
import { selectTableExists } from '../../core/system-catalog/sqlite-catalog.js'
import type { ReplicationEngine } from '../engine/engine.js'
import { selectSharedPointHlc } from '../engine/history-rollback.js'
import { historyOrigins } from '../engine/term-history.js'
import { withLocalRolledBackChanges } from '../local-rolled-back-changes.js'
import { syncDirectory } from './staging.js'

const KEPT_CHANGES_PER_READ = 64

/**
 * Describes the full copy that is about to replace a replica's database.
 *
 * @internal
 */
export interface IncomingCopy {
  /** Opens a connection for reads, which the caller closes. */
  open(): Promise<SQLiteConnection>
  primaryNodeId: string
  term: bigint
}

async function sharedPointHlc(
  live: SQLiteConnection,
  incoming: IncomingCopy,
  origins: readonly string[],
): Promise<string | null> {
  let page = await selectHistoryChangesBeforeSeq(live, CHANGES_TABLE, origins, null, KEPT_CHANGES_PER_READ)
  if (!page.length) return null
  const copy = await incoming.open()
  try {
    if (!(await selectTableExists(copy, CHANGES_TABLE))) return null
    const oldest = await (await copy.prepare(selectMinChangeSeqSql(CHANGES_TABLE))).get<{ seq: unknown }>()
    if (oldest?.seq === null || oldest?.seq === undefined) return null
    const floor = seqFromColumn(oldest.seq)
    for (;;) {
      const last = page.at(-1)
      if (!last) return null
      const held = await selectChangeTxIds(
        copy,
        CHANGES_TABLE,
        page.map(change => change.seq),
      )
      for (const change of page) {
        if (change.seq < floor) return null
        if (held.get(change.seq) === change.txId) return selectSharedPointHlc(live, change)
      }
      page = await selectHistoryChangesBeforeSeq(live, CHANGES_TABLE, origins, last.seq, KEPT_CHANGES_PER_READ)
    }
  } finally {
    await copy.close()
  }
}

async function* rowsInDatabase(live: SQLiteConnection): AsyncGenerator<RolledBackChangeRow[]> {
  if (!(await selectTableExists(live, ROLLED_BACK_CHANGES_TABLE))) return
  let after = 0n
  for (;;) {
    const rows = await selectRolledBackChangeRows(live, after, KEPT_CHANGES_PER_READ)
    const last = rows.at(-1)
    if (!last) return
    yield rows
    after = BigInt(last.id)
  }
}

async function* unsharedChanges(
  engine: ReplicationEngine,
  live: SQLiteConnection,
  copy: IncomingCopy,
): AsyncGenerator<RolledBackChangeRow[]> {
  if (!(await selectTableExists(live, CHANGES_TABLE))) return
  const origins = historyOrigins(engine)
  const cut = await sharedPointHlc(live, copy, origins)
  const unshared: UnsharedChanges = cut === null ? { notFromPrimary: copy.primaryNodeId } : { afterHlc: cut }
  const stamp = { term: copy.term, nowSeconds: Date.now() / 1000 }
  let after = 0n
  for (;;) {
    const rows = await selectUnsharedChanges(
      live,
      CHANGES_TABLE,
      origins,
      unshared,
      stamp,
      after,
      KEPT_CHANGES_PER_READ,
    )
    const last = rows.at(-1)
    if (!last) return
    yield rows
    after = BigInt(last.seq)
  }
}

async function* changesToKeep(
  engine: ReplicationEngine,
  live: SQLiteConnection,
  copy?: IncomingCopy,
): AsyncGenerator<RolledBackChangeRow[]> {
  yield* rowsInDatabase(live)
  if (copy) yield* unsharedChanges(engine, live, copy)
}

async function endsInHistoryOf(copy: IncomingCopy, live: SQLiteConnection): Promise<boolean> {
  if (!(await selectTableExists(live, PAGE_COMMITS_TABLE))) return false
  const latest = await selectPageCommit(live)
  if (latest === null || (await selectMaxAssignedChangeSeq(live)) !== latest.sequence) return false
  const conn = await copy.open()
  try {
    return (await selectPageCommit(conn, latest.commitId))?.sequence === latest.sequence
  } finally {
    await conn.close()
  }
}

/**
 * Keeps this node's rolled-back changes in the store outside the replicated database before a level 6 database
 * replaces the current one: the changes that the database's table of rolled-back changes holds and, for a full copy,
 * every history change that the copy's primary can lack, by the rules that a full copy follows below level 6. The
 * store commits them and flushes its directory before this function returns, so a crash after the replacement loses
 * none of them, and a repeated call keeps each change once. When the history of the full copy includes the newest commit
 * of the current database, the copy has every change, so the function reads no other page of the current database.
 *
 * @param engine - The engine of the node whose database the copy replaces.
 * @param live - The writer of the current database, which the caller holds so that no write lands meanwhile.
 * @param copy - The verified full copy and the primary and term that sent it, or undefined for the level 6 upgrade
 * snapshot and for a new level 6 group.
 * @returns A promise that settles once the store holds the changes.
 * @internal
 */
export async function keepRolledBackChanges(
  engine: ReplicationEngine,
  live: SQLiteConnection,
  copy?: IncomingCopy,
): Promise<void> {
  if (copy && (await endsInHistoryOf(copy, live))) return
  const pages = changesToKeep(engine, live, copy)
  try {
    const first = await pages.next()
    if (first.done) return
    await withLocalRolledBackChanges(engine.database, true, store =>
      store.transaction(async tx => {
        const keep = await prepareUpsertLocalRolledBackChange(tx)
        for (const row of first.value) await keep(row)
        for await (const rows of pages) for (const row of rows) await keep(row)
      }),
    )
    await syncDirectory(localRolledBackChangesPath(engine.database.path))
  } finally {
    await pages.return(undefined)
  }
}
