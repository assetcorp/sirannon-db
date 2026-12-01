import type { StagedGroupEntry, StagedGroupSource } from '../../core/sync/batch-applier.js'
import { attributeChangeSeqs } from '../../core/sync/change-seqs.js'
import { computeChecksum } from '../../core/sync/checksum.js'
import { BatchValidationError } from '../errors.js'
import type { ApplyResult, ReplicationBatch } from '../types.js'
import { resolverFor } from './coordinator-authority.js'
import type { ReplicationEngine } from './engine.js'
import { applyInAnchoredTerm } from './history-anchor.js'

function signal() {
  let wake = () => {}
  const promise = new Promise<void>(resolve => {
    wake = resolve
  })
  return { promise, wake }
}

class TransactionSource implements StagedGroupSource {
  private available = signal()
  private consumed = signal()
  private entries: StagedGroupEntry[] | null = null
  private delivered = false
  private finished = false
  private failure: Error | null = null

  constructor(
    readonly peer: string,
    readonly term: bigint | undefined,
    readonly txId: string,
    readonly committed: bigint,
    public staged: bigint,
  ) {}

  abort(): void {
    this.failure = new BatchValidationError('The replication stream closed before the transaction committed')
    this.available.wake()
    this.consumed.wake()
  }

  put(entries: StagedGroupEntry[], finished: boolean): Promise<void> {
    this.assertOpen()
    this.entries = entries
    this.finished = finished
    this.consumed = signal()
    this.available.wake()
    return this.consumed.promise
  }

  assertOpen(): void {
    if (this.failure) throw this.failure
  }

  async nextBatch(): Promise<StagedGroupEntry[]> {
    if (this.delivered) {
      this.delivered = false
      this.consumed.wake()
    }
    while (!this.entries) {
      this.assertOpen()
      if (this.finished) return []
      await this.available.promise
    }
    this.assertOpen()
    const entries = this.entries
    this.entries = null
    this.delivered = true
    this.available = signal()
    return entries
  }
}

interface OpenTransaction {
  source: TransactionSource
  done: Promise<ApplyResult | null>
}
const open = new WeakMap<ReplicationEngine, OpenTransaction>()

/** Rolls back the transaction on a departed stream before another peer or term can use its rows.
 * @param engine - The receiving group.
 * @param peer - The disconnected peer, or undefined when the entire group closes.
 * @returns A promise that settles after SQLite has released the transaction.
 * @internal
 */
export async function abortTransactionStream(engine: ReplicationEngine, peer?: string): Promise<void> {
  const pending = open.get(engine)
  if (!pending || (peer !== undefined && pending.source.peer !== peer)) return
  pending.source.abort()
  await pending.done.catch(() => undefined)
}

function start(engine: ReplicationEngine, batch: ReplicationBatch, txId: string, committed: bigint): OpenTransaction {
  const source = new TransactionSource(batch.sourceNodeId, batch.primaryTerm, txId, committed, committed)
  const done = applyInAnchoredTerm(engine, batch, () =>
    engine.log.applyStream({
      source,
      replicationSource: source.peer,
      resolver: table => resolverFor(engine, table),
      withinTx: async () => {
        source.assertOpen()
        if (!engine.running || engine.coordinatorState?.primaryTerm !== source.term)
          throw new BatchValidationError('The primary term changed before the replica committed')
      },
    }),
  ).finally(() => {
    if (open.get(engine)?.source === source) open.delete(engine)
  })
  const pending = { source, done }
  open.set(engine, pending)
  return pending
}

/** Applies a replication batch and returns the highest committed sequence that the replica may acknowledge.
 * @param engine - The replica that owns the writer.
 * @param batch - The batch whose peer and term have passed admission.
 * @returns The committed position, schema effects, and whether a transaction remains open, or null for a stale term.
 * @internal
 */
export async function applyReceivedBatch(engine: ReplicationEngine, batch: ReplicationBatch) {
  const peer = batch.sourceNodeId
  let pending = open.get(engine)
  const applied = pending?.source.committed ?? (await engine.log.getLastAppliedSeq(peer))
  const cursor = pending?.source.staged ?? applied
  if (
    pending &&
    (pending.source.peer !== peer ||
      pending.source.term !== batch.primaryTerm ||
      batch.afterSeq !== cursor ||
      batch.changes[0]?.txId !== pending.source.txId)
  ) {
    await abortTransactionStream(engine)
    throw new BatchValidationError('The batch does not continue the open transaction')
  }
  if ((batch.afterSeq ?? 0n) > cursor) throw new BatchValidationError('The replica does not hold the preceding batch')
  const resolver = (table: string) => resolverFor(engine, table)
  if (!pending && !batch.txContinues) {
    const result = await applyInAnchoredTerm(engine, batch, () => engine.log.applyBatch(batch, resolver))
    return (
      result && {
        committed: batch.toSeq > applied ? batch.toSeq : applied,
        staged: false,
        droppedTables: result.droppedTables,
        ddl: batch.changes.some(c => c.operation === 'ddl'),
      }
    )
  }
  if (
    (engine.coordinatorState?.featureLevel ?? 0) < 4 ||
    batch.changes.length === 0 ||
    computeChecksum(batch.changes) !== batch.checksum
  )
    throw new BatchValidationError('Invalid streamed replication batch')
  const seqs = attributeChangeSeqs(batch)
  if (seqs.some(values => values.length !== 1))
    throw new BatchValidationError('A streamed batch requires one sequence per change')
  let committed = applied
  let ddl = false
  const droppedTables: string[] = []
  for (let offset = 0; offset < batch.changes.length; ) {
    const first = offset
    const txId = batch.changes[first].txId
    while (offset < batch.changes.length && batch.changes[offset].txId === txId) offset++
    const continues = offset === batch.changes.length && batch.txContinues === true
    const changes = batch.changes.slice(first, offset)
    const positions = seqs.slice(first, offset).map(([seq]) => seq)
    const last = positions[positions.length - 1]
    if (last <= committed) continue
    if (positions[0] <= committed || !txId)
      throw new BatchValidationError('Invalid transaction boundary in the replication batch')
    if (continues && !pending) pending = start(engine, batch, txId, committed)
    if (pending) {
      const { source, done } = pending
      if (source.txId !== txId) throw new BatchValidationError('Unexpected transaction ID in a continuation')
      source.staged = last
      const consumed = source.put(
        changes.map((change, index) => ({ change, seq: positions[index] })),
        !continues,
      )
      if (continues) {
        await Promise.race([
          consumed,
          done.then(() => {
            throw new BatchValidationError('The replica closed the streamed transaction')
          }),
        ])
        source.assertOpen()
        return { committed, staged: true, droppedTables, ddl }
      }
      const result = await done
      if (!result) return null
      droppedTables.push(...result.droppedTables)
      ddl = true
      pending = undefined
    } else {
      const part = {
        ...batch,
        fromSeq: positions[0],
        toSeq: last,
        changes,
        changeSeqs: positions,
        txContinues: undefined,
        checksum: computeChecksum(changes),
      }
      const result = await applyInAnchoredTerm(engine, batch, () => engine.log.applyBatch(part, resolver))
      if (!result) return null
      droppedTables.push(...result.droppedTables)
      ddl ||= changes.some(c => c.operation === 'ddl')
    }
    committed = last
  }
  return { committed, staged: false, droppedTables, ddl }
}
