import type { ChangeLogGap } from '../core/cdc/change-log-gaps.js'
import type { ChangeEvent } from '../core/types.js'
import type { WSSendOutcome } from './ws-connection.js'
import type { DeviceFramePacker } from './ws-device-frames.js'

/**
 * How the delivery window paces the stream. Under `perTransaction`, which suits
 * a device that applies each transaction from memory, the stream checks the
 * window only before a new transaction starts, so the device receives a
 * transaction larger than the window whole. Under `perEvent`, which suits a
 * device that stages changes to disk and acknowledges them as it stages them,
 * the stream can pause at any event, because the device keeps sending
 * acknowledgements in the middle of a transaction.
 */
export type DeviceStreamPacing = 'perTransaction' | 'perEvent'

export interface DeviceStreamDeps {
  deviceId: string
  /** The highest sequence that the device had acknowledged when it subscribed, or `null` when it had no cursor. */
  storedCursor: bigint | null
  maxUnacknowledgedChanges: number
  pacing: DeviceStreamPacing
  packer: DeviceFramePacker | null
  sendEvent(event: ChangeEvent): WSSendOutcome
  socketBuffered(): number
  socketCongested(): boolean
  flushSocket(): void
  socketCheckIntervalMs: number
  onOverload(): void
  onFault(err: unknown): void
  readLog(afterSeq: bigint, upToSeq: bigint, limit: number): Promise<ChangeEvent[]>
  logCursor(): bigint
  logGaps: () => readonly ChangeLogGap[]
  logCursorAtTxBoundary(): boolean
  transform(event: ChangeEvent): ChangeEvent | null
}
