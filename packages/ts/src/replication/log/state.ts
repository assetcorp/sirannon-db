import type { SQLiteConnection } from '../../core/driver/types.js'
import { openColumnVersions } from '../../core/sync/column-versions/open.js'
import { HLC } from '../../core/sync/hlc.js'
import { HLC_CLOCK_META_KEY, isWellFormedHlc, persistHlcClock } from '../../core/sync/hlc-store.js'
import {
  selectCompletedSyncTableNames,
  selectHistoryBase,
  selectMaxAppliedSourceSeq,
  selectMaxAssignedChangeSeq,
  selectMaxChangeHlc,
  selectMaxChangeSeq,
  selectMaxNodeChangeSeq,
  selectMetaValue,
  selectPeerAckedSeq,
  selectSyncMetaRow,
  upsertPeerAckedSeq,
  upsertSyncMeta,
  upsertSyncTableStatus,
} from '../../core/system-catalog/index.js'
import type { SyncPhase } from '../types.js'

export class StateOps {
  private readonly activeSyncSnapshotSeqs = new Map<bigint, number>()

  constructor(private readonly conn: SQLiteConnection) {}

  async recoverMaxObservedHlc(changesTable: string): Promise<string | null> {
    const versions = (await (await openColumnVersions(this.conn))?.latestHlc()) ?? null
    return mergeCandidate(await this.recoverMaxHistoryHlc(changesTable), versions)
  }

  /**
   * Stores the latest timestamp of the file as its clock, unless the stored clock is at or past it.
   *
   * @param changesTable - The change log table.
   * @returns A promise that settles after the write.
   */
  async persistLatestHlc(changesTable: string): Promise<void> {
    const clock = mergeCandidate(null, await selectMetaValue(this.conn, HLC_CLOCK_META_KEY))
    const latest = mergeCandidate(clock, await this.recoverMaxObservedHlc(changesTable))
    if (latest !== null && latest !== clock) await persistHlcClock(this.conn, latest)
  }

  /**
   * Returns the latest timestamp of a database in a group with page replication.
   *
   * The first page commit of a group stores a clock at or past every timestamp in the file, and each later write of a
   * primary stores the clock again. The function can therefore read a few pages in place of the version of every row,
   * which it needs only when the file holds no clock.
   *
   * @param changesTable - The change log table.
   * @returns The timestamp, or `null` when the database holds none.
   */
  async recoverInstalledHlc(changesTable: string): Promise<string | null> {
    const clock = mergeCandidate(null, await selectMetaValue(this.conn, HLC_CLOCK_META_KEY))
    if (clock === null) return this.recoverMaxObservedHlc(changesTable)
    return mergeCandidate(clock, await this.recoverMaxHistoryHlc(changesTable))
  }

  private async recoverMaxHistoryHlc(changesTable: string): Promise<string | null> {
    const logged = mergeCandidate(null, await selectMaxChangeHlc(this.conn, changesTable))
    return mergeCandidate(logged, (await selectHistoryBase(this.conn))?.hlc ?? null)
  }

  getLastAppliedSeq(fromNodeId: string): Promise<bigint> {
    return selectMaxAppliedSourceSeq(this.conn, fromNodeId)
  }

  setLastAppliedSeq(fromNodeId: string, seq: bigint): Promise<void> {
    return upsertPeerAckedSeq(this.conn, fromNodeId, seq, Date.now() / 1000)
  }

  getPeerAckedSeq(peerNodeId: string): Promise<bigint> {
    return selectPeerAckedSeq(this.conn, peerNodeId)
  }

  async getLocalSeq(changesTable: string): Promise<bigint> {
    return selectMaxChangeSeq(this.conn, changesTable)
  }

  getNodeChangeSeq(changesTable: string, nodeId: string): Promise<bigint> {
    return selectMaxNodeChangeSeq(this.conn, changesTable, nodeId)
  }

  getPosition(changesTable: string): Promise<bigint> {
    return selectMaxAssignedChangeSeq(this.conn, changesTable)
  }

  getLowestActiveSyncSeq(): bigint | null {
    let lowest: bigint | null = null
    for (const syncSeq of this.activeSyncSnapshotSeqs.keys()) {
      if (lowest === null || syncSeq < lowest) lowest = syncSeq
    }
    return lowest
  }

  registerActiveSyncSeq(seq: bigint): void {
    this.activeSyncSnapshotSeqs.set(seq, (this.activeSyncSnapshotSeqs.get(seq) ?? 0) + 1)
  }

  unregisterActiveSyncSeq(seq: bigint): void {
    const remaining = (this.activeSyncSnapshotSeqs.get(seq) ?? 0) - 1
    if (remaining > 0) this.activeSyncSnapshotSeqs.set(seq, remaining)
    else this.activeSyncSnapshotSeqs.delete(seq)
  }

  setSyncTableStatus(table: string, status: string, rowCount?: number, pkHash?: string): Promise<void> {
    return upsertSyncTableStatus(this.conn, {
      tableName: table,
      status,
      rowCount: rowCount ?? 0,
      pkHash: pkHash ?? '',
      completedAt: status === 'completed' ? Date.now() / 1000 : null,
    })
  }

  setSyncMeta(phase: SyncPhase, snapshotSeq?: bigint, sourcePeerId?: string, requestId?: string): Promise<void> {
    return upsertSyncMeta(this.conn, {
      status: phase,
      snapshotSeq,
      sourcePeerId,
      startedAt: phase === 'syncing' ? Date.now() / 1000 : null,
      requestId,
    })
  }

  async getSyncState(): Promise<{
    phase: SyncPhase
    completedTables: string[]
    snapshotSeq: bigint | null
    sourcePeerId: string | null
  }> {
    const meta = await selectSyncMetaRow(this.conn)

    if (!meta) {
      return { phase: 'ready', completedTables: [], snapshotSeq: null, sourcePeerId: null }
    }

    return {
      phase: meta.status as SyncPhase,
      completedTables: await selectCompletedSyncTableNames(this.conn),
      snapshotSeq: meta.snapshotSeq,
      sourcePeerId: meta.sourcePeerId,
    }
  }

  async isSyncCompleted(): Promise<boolean> {
    const meta = await selectSyncMetaRow(this.conn)
    return meta?.status === 'ready'
  }
}

function mergeCandidate(current: string | null, candidate: string | null): string | null {
  if (candidate === null || candidate.length === 0) return current
  if (!isWellFormedHlc(candidate)) return current
  if (current === null) return candidate
  return HLC.compare(candidate, current) > 0 ? candidate : current
}
