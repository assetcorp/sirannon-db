import type { SQLiteConnection } from '../driver/types.js'
import { selectOutboundChangesSql, selectOutboundHistoryChangesSql } from '../system-catalog/index.js'
import { changeBytes, changeSizeBound } from './change-bytes.js'
import { computeChecksum } from './checksum.js'
import { HLC } from './hlc.js'
import type { ChangeRow } from './internal-types.js'
import { loggedChange } from './logged-change.js'
import type { PkResolver } from './pk.js'
import type { ReplicationBatch, ReplicationChange } from './types.js'

export class BatchReader {
  constructor(
    private readonly conn: SQLiteConnection,
    private readonly localNodeId: string,
    private readonly changesTable: string,
    private readonly pkResolver: PkResolver,
    private readonly excludeDdl = false,
    private readonly describeTransactions = false,
  ) {}

  async readBatch(
    afterSeq: bigint,
    batchSize: number,
    origins?: readonly string[],
    describeTransactions = this.describeTransactions,
    maxBytes?: number,
  ): Promise<ReplicationBatch | null> {
    const limit = describeTransactions ? batchSize + 1 : batchSize
    const rows = (
      origins
        ? await (await this.conn.prepare(selectOutboundHistoryChangesSql(this.changesTable, origins.length))).all(
            afterSeq.toString(),
            ...origins,
            limit,
          )
        : await (await this.conn.prepare(selectOutboundChangesSql(this.changesTable, this.excludeDdl))).all(
            afterSeq.toString(),
            this.localNodeId,
            limit,
          )
    ) as ChangeRow[]
    let next = rows.length > batchSize ? rows.pop() : undefined

    if (rows.length === 0) {
      return null
    }

    let batchBytes = 0
    const changes: ReplicationChange[] = []
    let minHlc = rows[0].hlc
    let maxHlc = rows[0].hlc

    for (const row of rows) {
      const change = await loggedChange(row, this.pkResolver)
      if (maxBytes !== undefined) {
        const bound = changeSizeBound(row) + 16
        const bytes = batchBytes + bound <= maxBytes ? bound : changeBytes(change) + 16
        if (changes.length && batchBytes + bytes > maxBytes) {
          next = row
          break
        }
        batchBytes += bytes
      }
      changes.push(change)

      if (HLC.compare(row.hlc, minHlc) < 0) {
        minHlc = row.hlc
      }
      if (HLC.compare(row.hlc, maxHlc) > 0) {
        maxHlc = row.hlc
      }
    }

    const fromSeq = BigInt(rows[0].seq)
    const toSeq = BigInt(rows[changes.length - 1].seq)
    const checksum = computeChecksum(changes)

    const batch: ReplicationBatch = {
      sourceNodeId: this.localNodeId,
      batchId: `${this.localNodeId}-${fromSeq}-${toSeq}`,
      fromSeq,
      toSeq,
      hlcRange: { min: minHlc, max: maxHlc },
      changes,
      checksum,
    }
    if (describeTransactions) {
      if (next !== undefined && next.tx_id !== '' && next.tx_id === rows[changes.length - 1].tx_id) {
        batch.txContinues = true
      }
      if (this.describeTransactions || batch.txContinues || toSeq - fromSeq + 1n !== BigInt(changes.length))
        batch.changeSeqs = rows.slice(0, changes.length).map(row => BigInt(row.seq))
    }
    return batch
  }
}
