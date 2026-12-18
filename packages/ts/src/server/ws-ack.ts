import { SirannonError } from '../core/errors.js'
import { SEQ_STRING_RE } from '../core/sync/validators.js'
import { DEVICE_CURSOR_DROPPED_REASON, WS_CLOSE_DEVICE_CURSOR_DROPPED } from './device-cursors.js'
import { DEVICE_SYNC_NOT_ACCEPTED_MESSAGE } from './http-common.js'
import { isValidDeviceId } from './sync-protocol.js'
import type { WSConnection } from './ws-connection.js'
import type { ConnectionState } from './ws-connection-state.js'
import type { WSSubscribeDeps } from './ws-subscribe.js'

export async function handleAckMessage(
  deps: WSSubscribeDeps,
  conn: WSConnection,
  state: ConnectionState,
  msg: Record<string, unknown>,
  id: string,
): Promise<void> {
  if (!deps.acceptDeviceSync) {
    deps.sendError(conn, id, 'DEVICE_SYNC_NOT_ACCEPTED', DEVICE_SYNC_NOT_ACCEPTED_MESSAGE)
    return
  }
  if (!isValidDeviceId(msg.deviceId)) {
    deps.sendError(conn, id, 'INVALID_MESSAGE', '"deviceId" must be a 32-hex device id')
    return
  }
  if (typeof msg.seq !== 'string' || !SEQ_STRING_RE.test(msg.seq)) {
    deps.sendError(conn, id, 'INVALID_MESSAGE', '"seq" must be a non-negative integer string')
    return
  }

  const deviceId = msg.deviceId
  const streams = [...state.deviceStreams.values()].filter(stream => stream.deviceId === deviceId)
  if (streams.length === 0) {
    deps.sendError(
      conn,
      id,
      'DEVICE_NOT_SUBSCRIBED',
      'An acknowledgement names a device this connection holds no subscription for',
    )
    return
  }

  const ctx = deps.cdc.get(state.database)
  if (ctx === undefined) {
    deps.sendError(conn, id, 'DATABASE_CLOSED', `Database '${state.databaseId}' is closed`)
    return
  }

  const seq = BigInt(msg.seq)
  const cursorHeld = streams.some(stream => stream.holdsCursor)
  try {
    const stored = await ctx.acks.record(deviceId, seq, cursorHeld)
    if (!stored) {
      conn.close(WS_CLOSE_DEVICE_CURSOR_DROPPED, DEVICE_CURSOR_DROPPED_REASON)
      return
    }
    for (const stream of streams) {
      stream.onAck(seq)
    }
    deps.sendResult(conn, id, { acked: true, seq: seq.toString() })
    for (const stream of streams) {
      stream.watchSocket()
    }
  } catch (err) {
    deps.sendSirannonError(conn, id, err)
    if (err instanceof SirannonError && err.code === 'STALE_PRIMARY') deps.closeFaulted(conn)
  }
}
