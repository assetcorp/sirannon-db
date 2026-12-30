import { UnreadableChangeError } from '../core/cdc/logged-row.js'
import { liesOutsideLog, missesChanges, readLogExtent } from '../core/cdc/resume-check.js'
import { filteredChange } from '../core/cdc/subscription.js'
import type { ChangeEvent, Subscription } from '../core/types.js'
import { DEVICE_CURSOR_DROPPED_REASON, storedDeviceCursor, WS_CLOSE_DEVICE_CURSOR_DROPPED } from './device-cursors.js'
import type { CDCContext } from './ws-cdc.js'
import type { WSConnection } from './ws-connection.js'
import type { ConnectionState } from './ws-connection-state.js'
import { DeviceFramePacker, deviceFrameTargetBytes } from './ws-device-frames.js'
import { DeviceChangeStream } from './ws-device-stream.js'
import { releaseUnattached, type WSSubscribeDeps } from './ws-subscribe.js'

class DroppedDeviceCursor extends Error {
  constructor() {
    super(DEVICE_CURSOR_DROPPED_REASON)
    this.name = 'DroppedDeviceCursor'
  }
}

export interface DeviceSubscribeRequest {
  id: string
  tables: readonly string[]
  filter: Record<string, unknown> | undefined
  sinceSeq: bigint | undefined
  clientEpoch: string | undefined
  deviceId: string
  stagedStream: boolean
}

export async function subscribeDevice(
  ctx: CDCContext,
  deps: WSSubscribeDeps,
  conn: WSConnection,
  state: ConnectionState,
  request: DeviceSubscribeRequest,
): Promise<void> {
  const { id, tables, filter, sinceSeq, clientEpoch, deviceId, stagedStream } = request

  let stream: DeviceChangeStream
  let boundary: bigint
  let resync: boolean
  let epoch: string
  let subscription: Subscription | null = null
  let logBound = (): bigint | null => sinceSeq ?? null
  const releaseLog = await state.database.holdChangeLog(() => logBound())
  try {
    for (const table of tables) {
      await state.database.watch(table)
    }
    const tracker = ctx.tracker
    const storedCursor = await ctx.read(conn => storedDeviceCursor(conn, deviceId))
    if (storedCursor !== null && sinceSeq !== undefined && storedCursor <= sinceSeq) logBound = () => null
    epoch = ctx.epoch
    const extent = sinceSeq === undefined ? null : await ctx.read(conn => readLogExtent(conn, tracker))
    boundary = tracker.cursor

    if (sinceSeq === undefined || extent === null) {
      resync = false
    } else {
      const minSeq = await ctx.read(conn => tracker.getMinSeq(conn))
      const foreignEpoch = clientEpoch !== undefined && clientEpoch !== ctx.epoch
      resync = foreignEpoch || liesOutsideLog(sinceSeq, extent) || missesChanges(sinceSeq, minSeq, boundary, extent)
    }

    const suppress = (event: ChangeEvent): boolean => event.origin === deviceId || event.origin === undefined
    const resumeFrom = resync || sinceSeq === undefined ? boundary : sinceSeq

    stream = new DeviceChangeStream(
      {
        deviceId,
        storedCursor,
        maxUnacknowledgedChanges: deps.maxUnacknowledgedChanges,
        pacing: stagedStream ? 'perEvent' : 'perTransaction',
        packer: stagedStream
          ? new DeviceFramePacker(id, data => deps.sendText(conn, data), deviceFrameTargetBytes(deps.socketResumeBytes))
          : null,
        sendEvent: event => deps.sendChange(conn, id, event),
        socketBuffered: () => conn.bufferedAmount(),
        socketCongested: () => conn.bufferedAmount() >= deps.socketResumeBytes,
        flushSocket: () => conn.flush(),
        socketCheckIntervalMs: ctx.pollIntervalMs,
        onOverload: () => deps.handleOverload(conn),
        onFault: err => {
          if (state.database.closed) return
          if (err instanceof DroppedDeviceCursor) {
            conn.close(WS_CLOSE_DEVICE_CURSOR_DROPPED, err.message)
            return
          }
          if (err instanceof UnreadableChangeError) {
            const resyncedThrough = tracker.cursor
            stream.restartAfter(resyncedThrough)
            deps.sendSubscribed(conn, id, resyncedThrough.toString(), ctx.epoch, true, deps.maxUnacknowledgedChanges)
            return
          }
          deps.closeFaulted(conn)
        },
        readLog: (afterSeq, upToSeq, limit) =>
          ctx.read(async conn => {
            const events = await tracker.readSinceTables(conn, tables, afterSeq, upToSeq, limit)
            if (stream.holdsCursor && (await storedDeviceCursor(conn, deviceId)) === null) {
              throw new DroppedDeviceCursor()
            }
            return events
          }),
        logCursor: () => ctx.tracker.cursor,
        logGaps: () => ctx.tracker.gaps,
        logCursorAtTxBoundary: () => ctx.tracker.pollEndedAtTxBoundary,
        transform: event => {
          if (suppress(event)) return null
          return filter === undefined ? event : filteredChange(event, filter)
        },
      },
      resumeFrom,
      resumeFrom < boundary ? 'catchup' : 'live',
    )
    logBound = () => stream.logBound

    const subscriptions = tables.map(table =>
      ctx.manager.subscribe(table, filter, event => {
        if (suppress(event)) return
        stream.receiveLive(event)
      }),
    )
    const removeBatchEnd = ctx.manager.addBatchEndListener(atTxBoundary => stream.onBatchEnd(atTxBoundary))

    subscription = {
      unsubscribe: () => {
        removeBatchEnd()
        stream.stop()
        releaseLog()
        state.deviceStreams.delete(id)
        for (const tableSubscription of subscriptions) {
          tableSubscription.unsubscribe()
        }
      },
    }
    const attachment = deps.attachSubscription(conn, id, subscription)
    if (attachment !== 'attached') {
      releaseUnattached(deps, conn, id, subscription, attachment)
      return
    }
    state.deviceStreams.set(id, stream)
  } catch (err) {
    releaseLog()
    if (subscription) deps.detachSubscription(conn, id, subscription)
    throw err
  }

  deps.sendSubscribed(conn, id, boundary.toString(), epoch, resync, deps.maxUnacknowledgedChanges)
  stream.start()
}
