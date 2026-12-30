import { UnreadableChangeError } from '../cdc/logged-row.js'
import type { SQLiteConnection } from '../driver/types.js'
import { selectChangePageSql, selectMaxWideChangeSeq } from '../system-catalog/changes-table.js'
import { selectOutboundChangesSql, selectOutboundHistoryChangesSql } from '../system-catalog/index.js'
import { changeBytes, changeSizeBound } from './change-bytes.js'
import { computeChecksum } from './checksum.js'
import { HLC } from './hlc.js'
import type { ChangeRow } from './internal-types.js'
import { loggedChange } from './logged-change.js'
import type { PkResolver } from './pk.js'
import type { RowKey } from './row-identity.js'
import type { ReplicationBatch, ReplicationChange } from './types.js'

export class BatchReader {
  private wideThrough = 0n
  constructor(
    private readonly conn: SQLiteConnection,
    private readonly localNodeId: string,
    private readonly changesTable: string,
    private readonly pkResolver: PkResolver,
    private readonly outbox = false,
  ) {}

  async recoverReadBounds(): Promise<void> {
    this.wideThrough = await selectMaxWideChangeSeq(this.conn, this.changesTable)
  }

  noteWideChange(seq: bigint): void {
    if (seq > this.wideThrough) this.wideThrough = seq
  }

  async readBatch(
    afterSeq: bigint,
    batchSize: number,
    origins?: readonly string[],
    describeTransactions = this.outbox,
    maxBytes?: number,
    onUnreadable?: (error: UnreadableChangeError) => void,
  ): Promise<ReplicationBatch | null> {
    const count = maxBytes === undefined ? batchSize : Math.min(batchSize, Math.max(1, Math.ceil(maxBytes / 16)))
    const limit = describeTransactions ? count + 1 : count
    const sql = origins
      ? selectOutboundHistoryChangesSql(this.changesTable, origins.length)
      : selectOutboundChangesSql(this.changesTable, this.outbox)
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
    const kept: ChangeRow[] = []
    const keys = new Map<string, RowKey>()
    for (const row of rows) {
      const change = await this.readChange(row, keys)
      if (change instanceof UnreadableChangeError) {
        onUnreadable?.(change)
        continue
      }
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
      kept.push(row)
    }
    const lastRow = kept.at(-1)
    if (lastRow === undefined) {
      const skippedThrough = BigInt(rows[rows.length - 1].seq)
      return this.readBatch(skippedThrough, batchSize, origins, describeTransactions, maxBytes, onUnreadable)
    }

    const clocks = kept.map(row => row.hlc)
    const minHlc = clocks.reduce((least, hlc) => (HLC.compare(hlc, least) < 0 ? hlc : least))
    const maxHlc = clocks.reduce((greatest, hlc) => (HLC.compare(hlc, greatest) > 0 ? hlc : greatest))
    const fromSeq = BigInt(kept[0].seq)
    const toSeq = BigInt(lastRow.seq)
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
      if (
        next !== undefined &&
        next.tx_id !== '' &&
        next.tx_id === lastRow.tx_id &&
        (!this.outbox || !((await this.readChange(next, keys)) instanceof UnreadableChangeError))
      ) {
        batch.txContinues = true
      }
      if (this.outbox || batch.txContinues || toSeq - fromSeq + 1n !== BigInt(changes.length))
        batch.changeSeqs = kept.map(row => BigInt(row.seq))
    }
    return batch
  }

  private async readChange(
    row: ChangeRow,
    keys: Map<string, RowKey>,
  ): Promise<ReplicationChange | UnreadableChangeError> {
    try {
      return await loggedChange(row, this.pkResolver, keys)
    } catch (error) {
      if (this.outbox && error instanceof UnreadableChangeError) return error
      throw error
    }
  }
}
