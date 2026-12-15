import { isRefusalCloseCode, refusalErrorCode } from '../../core/ws-handshake.js'
import { RemoteError } from '../types.js'
import { runtimeSupportsHandshakeHeaders } from './ws-headers.js'

export type ClientWebSocket = InstanceType<typeof WebSocket>

export interface WSCloseInfo {
  code: number
  reason: string
}

export interface WSConnectCallbacks {
  onConnected: (ws: ClientWebSocket) => void
  onRefused: (error: RemoteError) => void
  onDisconnected: (error: RemoteError) => void
  onMessage: (raw: string) => void
}

const WS_CLOSE_DATABASE_UNAVAILABLE = 1008
const WS_CLOSE_MESSAGE_TOO_BIG = 1009
const WS_CLOSE_INTERNAL_ERROR = 1011
const WS_CLOSE_OVERLOADED = 4290
const WS_CLOSE_DEVICE_CURSOR_DROPPED = 4410
const SINGLE_CONNECTION_CLOSE_CODES: ReadonlySet<number> = new Set([
  WS_CLOSE_DATABASE_UNAVAILABLE,
  WS_CLOSE_MESSAGE_TOO_BIG,
  WS_CLOSE_INTERNAL_ERROR,
  WS_CLOSE_OVERLOADED,
  WS_CLOSE_DEVICE_CURSOR_DROPPED,
])

/**
 * The `CONNECTION_ERROR` that a client raises when the server closes one connection with a close frame and keeps
 * serving its other connections, such as when it unloads that connection's database. When a read fails with this
 * error, a topology client retries the read and keeps sending the reads of other databases to that server.
 *
 * @internal
 */
export class ConnectionClosedByEndpoint extends RemoteError {}

function disconnectError(close: WSCloseInfo): RemoteError {
  const message = 'WebSocket disconnected'
  return SINGLE_CONNECTION_CLOSE_CODES.has(close.code)
    ? new ConnectionClosedByEndpoint('CONNECTION_ERROR', message)
    : new RemoteError('CONNECTION_ERROR', message)
}

export interface WSHandshakeOptions {
  protocols?: string | string[]
  headers?: Record<string, string>
  timeoutMs?: number
}

interface HeaderCapableWebSocket {
  new (
    url: string,
    init: { headers: Record<string, string>; protocols?: string | string[] },
  ): InstanceType<typeof WebSocket>
}

function createSocket(url: string, options: WSHandshakeOptions): ClientWebSocket {
  const { protocols, headers } = options

  if (headers !== undefined && Object.keys(headers).length > 0 && runtimeSupportsHandshakeHeaders()) {
    const construct = WebSocket as unknown as HeaderCapableWebSocket
    return new construct(url, protocols === undefined ? { headers } : { headers, protocols })
  }

  return protocols === undefined ? new WebSocket(url) : new WebSocket(url, protocols)
}

function readCloseInfo(event: CloseEvent): WSCloseInfo {
  const raw = event as { code?: number; reason?: string }
  return {
    code: typeof raw.code === 'number' ? raw.code : 0,
    reason: typeof raw.reason === 'string' ? raw.reason : '',
  }
}

function refusalError(close: WSCloseInfo): RemoteError {
  const detail = close.reason.length > 0 ? close.reason : 'no reason given'
  return new RemoteError(refusalErrorCode(close.code), `The server refused the WebSocket connection: ${detail}`)
}

export function openWebSocket(url: string, options: WSHandshakeOptions, callbacks: WSConnectCallbacks): Promise<void> {
  return new Promise<void>((resolve, reject) => {
    let settled = false
    let handshakeTimer: ReturnType<typeof setTimeout> | undefined
    const ws = createSocket(url, options)

    const onOpen = () => {
      clearTimeout(handshakeTimer)
      settled = true
      callbacks.onConnected(ws)
      resolve()
    }

    const onError = () => {
      if (!settled) {
        clearTimeout(handshakeTimer)
        settled = true
        reject(new RemoteError('CONNECTION_ERROR', `Failed to connect to ${url}`))
      }
    }

    const onClose = (event: CloseEvent) => {
      clearTimeout(handshakeTimer)
      ws.removeEventListener('open', onOpen)
      ws.removeEventListener('error', onError)
      const close = readCloseInfo(event)
      const refusal = isRefusalCloseCode(close.code) ? refusalError(close) : null

      if (refusal) {
        callbacks.onRefused(refusal)
      }

      if (!settled) {
        settled = true
        reject(
          refusal ??
            new RemoteError('CONNECTION_ERROR', `Connection closed during handshake: ${close.code} ${close.reason}`),
        )
        return
      }

      callbacks.onDisconnected(disconnectError(close))
    }

    const onMessage = (event: MessageEvent) => {
      callbacks.onMessage(String(event.data))
    }

    ws.addEventListener('open', onOpen)
    ws.addEventListener('error', onError)
    ws.addEventListener('close', onClose)
    ws.addEventListener('message', onMessage)

    const timeoutMs = options.timeoutMs ?? 0
    if (timeoutMs > 0) {
      handshakeTimer = setTimeout(() => {
        if (settled) return
        settled = true
        ws.removeEventListener('open', onOpen)
        ws.removeEventListener('error', onError)
        ws.removeEventListener('close', onClose)
        ws.removeEventListener('message', onMessage)
        ws.close()
        reject(new RemoteError('TIMEOUT', `The WebSocket handshake with ${url} took longer than ${timeoutMs}ms`))
      }, timeoutMs)
    }
  })
}
