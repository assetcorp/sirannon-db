import { exceedsUtf8Bytes } from './limits.js'
import type { WSConnection } from './ws-connection.js'
import { WS_CLOSE_MESSAGE_TOO_BIG } from './ws-connection.js'
import type { WSFrameWriter } from './ws-frame-writer.js'

/**
 * A client message whose JSON parsed into an object with a string `type` and a string `id`.
 *
 * @internal
 */
export interface ParsedClientMessage {
  msg: Record<string, unknown>
  type: string
  id: string
}

/**
 * Parses one text frame from a client, and replies with an error or closes the socket when the frame is not a valid
 * message.
 *
 * @param conn - The socket that sent the frame.
 * @param data - The frame's text.
 * @param frames - The writer that sends the error reply.
 * @param maxPayloadLength - The largest frame, in UTF-8 bytes, that the server accepts.
 * @returns The parsed message, or `undefined` once the server has replied with an error or closed the socket.
 * @internal
 */
export function parseClientMessage(
  conn: WSConnection,
  data: string,
  frames: WSFrameWriter,
  maxPayloadLength: number,
): ParsedClientMessage | undefined {
  if (exceedsUtf8Bytes(data, maxPayloadLength)) {
    conn.close(WS_CLOSE_MESSAGE_TOO_BIG, 'PAYLOAD_TOO_LARGE')
    return undefined
  }

  let msg: Record<string, unknown>
  try {
    msg = JSON.parse(data) as Record<string, unknown>
  } catch {
    frames.sendError(conn, '', 'INVALID_JSON', 'Failed to parse message as JSON')
    return undefined
  }

  if (typeof msg !== 'object' || msg === null || Array.isArray(msg)) {
    frames.sendError(conn, '', 'INVALID_MESSAGE', 'Message must be a JSON object')
    return undefined
  }

  if (typeof msg.type !== 'string') {
    frames.sendError(conn, '', 'INVALID_MESSAGE', 'Message must have a string "type" field')
    return undefined
  }

  if (typeof msg.id !== 'string') {
    const echoId = typeof msg.id === 'number' || typeof msg.id === 'bigint' ? String(msg.id) : ''
    frames.sendError(conn, echoId, 'INVALID_MESSAGE', 'Message must have a string "id" field')
    return undefined
  }

  return { msg, type: msg.type, id: msg.id }
}
