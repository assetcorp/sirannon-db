import type { SQLiteConnection } from '../driver/types.js'
import { selectChangePageSql, selectMaxWideChangeSeq, WIDE_CHANGE_TEXT_BYTES } from '../system-catalog/changes-table.js'
import { selectOutboundChangesSql, selectOutboundHistoryChangesSql } from '../system-catalog/index.js'
import { changeBytes, changeSizeBound } from './change-bytes.js'
import { computeChecksum } from './checksum.js'
import { HLC } from './hlc.js'
import type { ChangeRow } from './internal-types.js'
import { loggedChange } from './logged-change.js'
import type { PkResolver } from './pk.js'
import type { ReplicationBatch, ReplicationChange } from './types.js'

export class BatchReader {
  private wideThrough = 0n
  constructor(
    private readonly conn: SQLiteConnection,
    private readonly localNodeId: string,
    private readonly changesTable: string,
    private readonly pkResolver: PkResolver,
    private readonly excludeDdl = false,
    private readonly describeTransactions = false,
  ) {}

  async recoverReadBounds(): Promise<void> {
    this.wideThrough = await selectMaxWideChangeSeq(this.conn, this.changesTable)
  }

  noteLogged(row: ChangeRow): void {
    if (3 * ((row.old_data?.length ?? 0) + (row.new_data?.length ?? 0)) > WIDE_CHANGE_TEXT_BYTES) {
      const seq = BigInt(row.seq)
      if (seq > this.wideThrough) this.wideThrough = seq
    }
  }

  async readBatch(
    afterSeq: bigint,
    batchSize: number,
    origins?: readonly string[],
    describeTransactions = this.describeTransactions,
    maxBytes?: number,
  ): Promise<ReplicationBatch | null> {
    const count = maxBytes === undefined ? batchSize : Math.min(batchSize, Math.max(1, Math.ceil(maxBytes / 16)))
    const limit = describeTransactions ? count + 1 : count
    const sql = origins
      ? selectOutboundHistoryChangesSql(this.changesTable, origins.length)
      : selectOutboundChangesSql(this.changesTable, this.excludeDdl)
    const params: unknown[] = [afterSeq.toString(), ...(origins ?? [this.localNodeId]), limit]
    const bounded = maxBytes !== undefined && (afterSeq < this.wideThrough || count > 1024)
    if (bounded) params.push(maxBytes * 4)
    const statement = await this.conn.prepare(bounded ? selectChangePageSql(this.changesTable, sql) : sql)
    const rows = await statement.all<ChangeRow & { lookahead?: number | bigint }>(...params)
    let next = rows.length > count || rows.at(-1)?.lookahead ? rows.pop() : undefined

    if (rows.length === 0) {
      return null
    }

    let batchBytes = 0
    let exact = false
    const changes: ReplicationChange[] = []
    let minHlc = rows[0].hlc
    let maxHlc = rows[0].hlc

    const keys = new Map<string, string[]>()
    for (const row of rows) {
      const change = await loggedChange(row, this.pkResolver, keys)
      if (maxBytes !== undefined) {
        const bound = changeSizeBound(row) + 16
        if (!exact && batchBytes + bound > maxBytes) {
          batchBytes = changes.reduce((total, prior) => total + changeBytes(prior) + 16, 0)
          exact = true
        }
        const bytes = exact ? changeBytes(change) + 16 : bound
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
