import type { ChangeEvent } from '../types.js'

const transactionEndCopies = new WeakMap<ChangeEvent, ChangeEvent>()

function transactionEndOf(event: ChangeEvent): ChangeEvent {
  let copy = transactionEndCopies.get(event)
  if (copy === undefined) {
    copy = { ...event, txEnd: true }
    transactionEndCopies.set(event, copy)
  }
  return copy
}

export class TransactionGrouper {
  private pending: ChangeEvent | undefined
  private stopped = false

  constructor(private readonly deliver: (event: ChangeEvent) => boolean) {}

  /** The sequence of the event that the grouper holds back until it knows whether the transaction ends there, or `null`. */
  get pendingSeq(): bigint | null {
    return this.pending?.seq ?? null
  }

  receive(event: ChangeEvent): boolean {
    if (this.stopped) return false

    const held = this.pending
    this.pending = undefined
    if (held !== undefined && !this.emit(held, held.txId !== event.txId)) {
      return false
    }

    if (event.txId === undefined) {
      return this.emit(event, true)
    }
    this.pending = event
    return true
  }

  flush(atTxBoundary: boolean): boolean {
    if (this.stopped) return false
    if (!atTxBoundary) return true
    const held = this.pending
    this.pending = undefined
    if (held === undefined) return true
    return this.emit(held, true)
  }

  /** Drops the event that the grouper holds back, so that no later call delivers it. */
  discard(): void {
    this.pending = undefined
  }

  private emit(event: ChangeEvent, txEnd: boolean): boolean {
    const outgoing = txEnd && event.txEnd !== true ? transactionEndOf(event) : event
    if (this.deliver(outgoing)) return true
    this.stopped = true
    this.pending = undefined
    return false
  }
}
