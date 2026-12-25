import { decodeWireRowsInPlace, encodeTaggedValues } from '../../core/cdc/encoding.js'
import type { BulkLoadDurability, ChangeEvent, Params, ReadConcern, WriteConcern } from '../../core/types.js'
import { withSirannonSubprotocol } from '../../core/ws-handshake.js'
import type { CheckpointResponse } from '../../server/checkpoint-protocol.js'
import type {
  AckResponse,
  BatchResponse,
  ExecuteResponse,
  LoadResponse,
  QueryColumnsResponse,
  QueryResponse,
  TransactionResponse,
  WSClientMessage,
} from '../../server/protocol.js'
import { type ColumnQueryRequest, columnQueryBody, columnsAnswerFrom } from '../column-answers.js'
import { toHttpUrl } from '../endpoint-urls.js'
import type { RequestIdentity } from '../http-json.js'
import type { LiveHandlers, RegistryDigestSource, RemoteSubscription, SubscribeOptions, Transport } from '../types.js'
import { RemoteError } from '../types.js'
import { checkpointOverHttp } from './http-checkpoint.js'
import type { ClientWebSocket } from './ws-connect.js'
import { openWebSocket } from './ws-connect.js'
import { routeServerMessage } from './ws-inbound.js'
import { LiveQueryRegistry } from './ws-live-state.js'
import { PendingRequests } from './ws-pending.js'
import {
  batchFrame,
  executeFrame,
  loadFrame,
  namedExecuteFrame,
  namedQueryFrame,
  queryFrame,
  transactionFrame,
} from './ws-request-frames.js'
import {
  type ActiveSubscription,
  markSubscriptionsDisconnected,
  restoreSubscriptions,
} from './ws-subscription-state.js'

const DEFAULT_REQUEST_TIMEOUT = 30_000

/**
 * Sends queries, writes, transactions, batches, bulk loads, and change
 * subscriptions to sirannon-db over one WebSocket connection to
 * `ws(s)://host:port/db/{id}`.
 *
 * The transport opens the connection on first use. When `autoReconnect` is on
 * and a subscription or live query is open, it reconnects after a disconnect
 * and subscribes again; otherwise it reconnects on the next request.
 *
 * @public
 */
export class WebSocketTransport implements Transport {
  /** @internal */
  readonly carriesReadConcern = true
  private ws: ClientWebSocket | null = null
  private readonly url: string
  private readonly autoReconnect: boolean
  private readonly reconnectInterval: number
  private readonly requestTimeout: number
  private readonly protocols: string[] | undefined
  private readonly identity: RequestIdentity
  private refusal: RemoteError | null = null
  private readonly httpRequests = new Set<AbortController>()

  private readonly pending: PendingRequests
  private activeSubscriptions = new Map<string, ActiveSubscription>()
  private readonly liveQueries = new LiveQueryRegistry({
    request: message => this.request<void>(message),
    sendUnsubscribe: id => this.sendUnsubscribe(id),
    isClosed: () => this.closed,
  })
  private idCounter = 0
  private closed = false
  private connectPromise: Promise<void> | null = null
  private reconnectTimer: ReturnType<typeof setTimeout> | null = null
  private subscriptionsRestored = true
  private restorePromise: Promise<void> | null = null

  constructor(
    url: string,
    options?: {
      autoReconnect?: boolean
      reconnectInterval?: number
      requestTimeout?: number
      protocols?: string | string[]
    } & RequestIdentity,
  ) {
    this.url = url
    this.autoReconnect = options?.autoReconnect ?? true
    this.reconnectInterval = options?.reconnectInterval ?? 1000
    this.requestTimeout = options?.requestTimeout ?? DEFAULT_REQUEST_TIMEOUT
    this.protocols = withSirannonSubprotocol(options?.protocols)
    this.identity = { headers: options?.headers, credentials: options?.credentials }
    this.pending = new PendingRequests(this.requestTimeout)
  }

  /** Sends a read and returns its rows. */
  async query(sql: string, params?: Params, readConcern?: ReadConcern): Promise<QueryResponse> {
    await this.ensureConnected()
    const response = await this.request<QueryResponse>(queryFrame(this.nextId(), sql, params, readConcern))
    return { rows: decodeWireRowsInPlace(response.rows ?? []) as Record<string, unknown>[] }
  }

  /** Sends a read that asks for each column's details with each row as an array, under the two limits. */
  async queryWithColumns(sql: string, params?: Params, request?: ColumnQueryRequest): Promise<QueryColumnsResponse> {
    await this.ensureConnected()
    const id = this.nextId()
    return columnsAnswerFrom(
      await this.request<unknown>({ type: 'query', id, ...columnQueryBody(sql, params, request) }),
    )
  }

  /** Sends one write. */
  async execute(sql: string, params?: Params): Promise<ExecuteResponse> {
    await this.ensureConnected()
    return this.request<ExecuteResponse>(executeFrame(this.nextId(), sql, params))
  }

  /** Sends several statements that the server executes in one transaction. */
  async transaction(statements: Array<{ sql: string; params?: Params }>): Promise<TransactionResponse> {
    await this.ensureConnected()
    return this.request<TransactionResponse>(transactionFrame(this.nextId(), statements))
  }

  /** Sends one statement with many parameter sets, which the server executes in one transaction. */
  async batch(sql: string, paramsBatch: Params[], writeConcern?: WriteConcern): Promise<BatchResponse> {
    await this.ensureConnected()
    return this.request<BatchResponse>(batchFrame(this.nextId(), sql, paramsBatch, writeConcern))
  }

  /** Sends a bulk load, which the server executes at relaxed durability. */
  async load(
    sql: string,
    paramsBatch: Params[],
    durability?: BulkLoadDurability,
    checkpoint?: boolean,
  ): Promise<LoadResponse> {
    await this.ensureConnected()
    return this.request<LoadResponse>(loadFrame(this.nextId(), sql, paramsBatch, durability, checkpoint))
  }

  /** Executes a registered read by name and returns its rows. */
  async queryNamed(name: string, args?: Record<string, unknown>, readConcern?: ReadConcern): Promise<QueryResponse> {
    await this.ensureConnected()
    const response = await this.request<QueryResponse>(namedQueryFrame(this.nextId(), name, args, readConcern))
    return { rows: decodeWireRowsInPlace(response.rows ?? []) as Record<string, unknown>[] }
  }

  /** Executes a registered write by name. */
  async executeNamed(
    name: string,
    args?: Record<string, unknown>,
    writeConcern?: WriteConcern,
  ): Promise<TransactionResponse> {
    await this.ensureConnected()
    return this.request<TransactionResponse>(namedExecuteFrame(this.nextId(), name, args, writeConcern))
  }

  /** Opens a live query on a registered read and passes its updates to the handlers. */
  async liveSubscribe(
    name: string,
    args: Record<string, unknown> | undefined,
    handlers: LiveHandlers,
    registryDigest?: RegistryDigestSource,
  ): Promise<RemoteSubscription> {
    await this.ensureConnected()
    return this.liveQueries.open(this.nextId(), name, args, handlers, registryDigest)
  }

  /** Opens a change subscription on a table. */
  async subscribe(
    table: string,
    filter: Record<string, unknown> | undefined,
    callback: (event: ChangeEvent) => void,
    options?: SubscribeOptions,
  ): Promise<RemoteSubscription> {
    await this.ensureConnected()
    const id = this.nextId()

    this.activeSubscriptions.set(id, {
      table,
      filter,
      callback,
      onError: options?.onError,
      onReset: options?.onReset,
      onSubscribed: options?.onSubscribed,
      deviceId: options?.deviceId,
      tables: options?.tables,
      schemaVersion: options?.schemaVersion,
      lastSeq: options?.sinceSeq,
      resumeSeq: options?.getResumeSeq,
      epoch: options?.epoch,
      stagedStream: options?.stagedStream,
      established: false,
    })

    try {
      const msg: WSClientMessage = {
        type: 'subscribe',
        id,
        table,
        ...(filter ? { filter: encodeTaggedValues(filter) as Record<string, unknown> } : {}),
        ...(options?.tables !== undefined ? { tables: [...options.tables] } : {}),
        ...(options?.sinceSeq !== undefined ? { sinceSeq: options.sinceSeq.toString() } : {}),
        ...(options?.epoch !== undefined ? { epoch: options.epoch } : {}),
        ...(options?.deviceId !== undefined ? { deviceId: options.deviceId } : {}),
        ...(options?.schemaVersion !== undefined ? { schemaVersion: options.schemaVersion } : {}),
        ...(options?.stagedStream === true ? { stagedStream: true } : {}),
      }
      await this.request<void>(msg)
    } catch (err) {
      this.activeSubscriptions.delete(id)
      throw err
    }

    return {
      unsubscribe: () => {
        this.activeSubscriptions.delete(id)
        this.sendUnsubscribe(id)
      },
    }
  }

  private sendUnsubscribe(id: string): void {
    if (this.ws && this.ws.readyState === WebSocket.OPEN) {
      this.ws.send(JSON.stringify({ type: 'unsubscribe', id }))
    }
  }

  /** @internal */
  async ack(deviceId: string, seq: bigint): Promise<AckResponse> {
    await this.ensureConnected()
    await this.restoreSubscriptions()
    const id = this.nextId()
    return this.request<AckResponse>({ type: 'ack', id, deviceId, seq: seq.toString() })
  }

  /**
   * Checkpoints the database's write-ahead log on the server and returns whether the checkpoint finished. The server
   * serves the checkpoint on its HTTP route only, so this sends one HTTP request to the same host and path.
   *
   * @returns Whether the checkpoint finished, with the frame counts that the server reports.
   */
  async checkpoint(): Promise<CheckpointResponse> {
    if (this.closed) throw new RemoteError('TRANSPORT_ERROR', 'Transport is closed')
    return checkpointOverHttp(
      toHttpUrl(this.url),
      this.identity,
      this.requestTimeout,
      this.httpRequests,
      () => this.closed,
      () => new RemoteError('TRANSPORT_ERROR', 'Transport closed'),
    )
  }

  /** Closes the transport and ends every subscription on it. */
  close(): void {
    this.closed = true
    this.cancelReconnect()
    for (const request of this.httpRequests) request.abort()
    this.pending.rejectAll(new RemoteError('TRANSPORT_ERROR', 'Transport closed'))
    this.activeSubscriptions.clear()
    this.liveQueries.clear()

    if (this.ws) {
      this.ws.close(1000, 'Client closed')
      this.ws = null
    }

    this.connectPromise = null
  }

  private nextId(): string {
    return `c_${++this.idCounter}_${Date.now()}`
  }

  private async ensureConnected(): Promise<void> {
    if (this.closed) {
      throw new RemoteError('TRANSPORT_ERROR', 'Transport is closed')
    }

    if (this.refusal) {
      throw this.refusal
    }

    if (this.ws && this.ws.readyState === WebSocket.OPEN) {
      return
    }

    if (!this.connectPromise) {
      this.connectPromise = this.connect().finally(() => {
        this.connectPromise = null
      })
    }

    return this.connectPromise
  }

  private connect(): Promise<void> {
    return openWebSocket(
      this.url,
      { protocols: this.protocols, headers: this.identity.headers, timeoutMs: this.requestTimeout },
      {
        onConnected: ws => {
          this.ws = ws
        },
        onRefused: error => {
          this.refusal = error
        },
        onDisconnected: error => {
          this.ws = null
          this.handleDisconnect(error)
        },
        onMessage: raw =>
          routeServerMessage(raw, {
            pending: this.pending,
            subscriptions: this.activeSubscriptions,
            live: this.liveQueries,
          }),
      },
    )
  }

  private handleDisconnect(error: RemoteError): void {
    this.pending.rejectAll(this.refusal ?? error)

    this.liveQueries.markDisconnected()
    markSubscriptionsDisconnected(this.activeSubscriptions)

    const restorable = this.activeSubscriptions.size + this.liveQueries.size
    if (restorable > 0) {
      this.subscriptionsRestored = false
    }
    if (this.autoReconnect && !this.closed && this.refusal === null && restorable > 0) {
      this.scheduleReconnect()
    }
  }

  private scheduleReconnect(): void {
    if (this.reconnectTimer !== null || this.closed) {
      return
    }

    this.reconnectTimer = setTimeout(async () => {
      this.reconnectTimer = null
      if (this.closed) return

      try {
        await this.ensureConnected()
        await this.restoreSubscriptions()
      } catch {
        if (!this.closed && this.refusal === null && this.activeSubscriptions.size + this.liveQueries.size > 0) {
          this.scheduleReconnect()
        }
      }
    }, this.reconnectInterval)
  }

  private restoreSubscriptions(): Promise<void> {
    if (this.subscriptionsRestored) return Promise.resolve()
    this.restorePromise ??= this.resubscribeAll().finally(() => {
      this.restorePromise = null
    })
    return this.restorePromise
  }

  private async resubscribeAll(): Promise<void> {
    this.subscriptionsRestored = true
    try {
      const unreachable = await restoreSubscriptions(
        this.activeSubscriptions,
        message => this.request<void>(message),
        () => this.closed,
      )
      await this.liveQueries.restart()
      if (unreachable !== null && !this.closed) throw unreachable
    } catch (err) {
      this.subscriptionsRestored = false
      throw err
    }
  }

  private request<T>(msg: WSClientMessage): Promise<T> {
    if (this.refusal) {
      return Promise.reject(this.refusal)
    }
    const socket = this.ws
    if (!socket || socket.readyState !== WebSocket.OPEN) {
      return Promise.reject(new RemoteError('CONNECTION_ERROR', 'WebSocket is not connected'))
    }
    return this.pending.start<T>(msg.id, () => socket.send(JSON.stringify(msg)))
  }

  private cancelReconnect(): void {
    if (this.reconnectTimer !== null) {
      clearTimeout(this.reconnectTimer)
      this.reconnectTimer = null
    }
  }
}
