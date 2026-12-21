import { decodeWireRowsInPlace, encodeTaggedValues } from '../../core/cdc/encoding.js'
import type { RequestCredentialsMode } from '../../core/server-options.js'
import type { BulkLoadDurability, ChangeEvent, Params, ReadConcern, WriteConcern } from '../../core/types.js'
import type { CheckpointResponse } from '../../server/checkpoint-protocol.js'
import type {
  BatchResponse,
  ErrorResponse,
  ExecuteResponse,
  LoadResponse,
  QueryColumnsResponse,
  QueryResponse,
  TransactionResponse,
} from '../../server/protocol.js'
import { type ColumnQueryRequest, columnQueryBody, columnsAnswerFrom } from '../column-answers.js'
import { DEFAULT_HTTP_REQUEST_TIMEOUT_MS, DEFAULT_REQUEST_CREDENTIALS, postJson } from '../http-json.js'
import type { RemoteSubscription, Transport } from '../types.js'
import { RemoteError } from '../types.js'

/**
 * Sends queries, writes, transactions, batches, bulk loads, and registered
 * operations to a sirannon-db server's HTTP routes with `fetch`. Change
 * subscriptions and live queries need a WebSocket connection, so use
 * {@link WebSocketTransport} for them.
 *
 * @public
 */
export class HttpTransport implements Transport {
  /** @internal */
  readonly carriesReadConcern = true
  private readonly baseUrl: string
  private readonly headers: Record<string, string>
  private readonly inFlight = new Set<AbortController>()
  private closed = false

  /**
   * Connects this transport to one database's HTTP routes.
   *
   * @param baseUrl - The URL of the database, including its `/db/{id}` path.
   * @param headers - The headers to send with every request.
   * @param checkpointTimeout - The checkpoint deadline in milliseconds, with zero disabling the deadline.
   * @param credentials - Whether a browser sends cookies with each request; the default sends none.
   */
  constructor(
    baseUrl: string,
    headers?: Record<string, string>,
    private readonly checkpointTimeout: number = DEFAULT_HTTP_REQUEST_TIMEOUT_MS,
    private readonly credentials: RequestCredentialsMode = DEFAULT_REQUEST_CREDENTIALS,
  ) {
    this.baseUrl = baseUrl.replace(/\/$/, '')
    this.headers = {
      'content-type': 'application/json',
      ...headers,
    }
  }

  /** Sends a read and returns its rows. */
  async query(sql: string, params?: Params, readConcern?: ReadConcern): Promise<QueryResponse> {
    const response = await this.post<QueryResponse>('/query', {
      sql,
      params: encodeTaggedValues(params),
      readConcern,
    })
    return { rows: decodeWireRowsInPlace(response.rows ?? []) as Record<string, unknown>[] }
  }

  /** Sends a read that asks for each column's details with each row as an array, under the two limits. */
  async queryWithColumns(sql: string, params?: Params, request?: ColumnQueryRequest): Promise<QueryColumnsResponse> {
    return columnsAnswerFrom(await this.post<unknown>('/query', columnQueryBody(sql, params, request)))
  }

  /** Sends one write. */
  async execute(sql: string, params?: Params): Promise<ExecuteResponse> {
    return this.post<ExecuteResponse>('/execute', { sql, params: encodeTaggedValues(params) })
  }

  /** Sends several statements that the server executes in one transaction. */
  async transaction(statements: Array<{ sql: string; params?: Params }>): Promise<TransactionResponse> {
    return this.post<TransactionResponse>('/transaction', {
      statements: statements.map(stmt => ({ sql: stmt.sql, params: encodeTaggedValues(stmt.params) })),
    })
  }

  /** Sends one statement with many parameter sets, which the server executes in one transaction. */
  async batch(sql: string, paramsBatch: Params[], writeConcern?: WriteConcern): Promise<BatchResponse> {
    return this.post<BatchResponse>('/batch', {
      sql,
      paramsBatch: paramsBatch.map(entry => encodeTaggedValues(entry)),
      writeConcern,
    })
  }

  /** Sends a bulk load, which the server executes at relaxed durability. */
  async load(
    sql: string,
    paramsBatch: Params[],
    durability?: BulkLoadDurability,
    checkpoint?: boolean,
  ): Promise<LoadResponse> {
    return this.post<LoadResponse>('/load', {
      sql,
      paramsBatch: paramsBatch.map(entry => encodeTaggedValues(entry)),
      durability,
      checkpoint,
    })
  }

  /**
   * Checkpoints the database's write-ahead log on the server within the configured checkpoint deadline.
   *
   * @returns Whether the checkpoint finished, with the frame counts that the server reports.
   */
  async checkpoint(): Promise<CheckpointResponse> {
    if (this.closed) throw closedTransportError()
    const request = new AbortController()
    this.inFlight.add(request)
    try {
      const answer = await postJson(
        `${this.baseUrl}/checkpoint`,
        {},
        { headers: this.headers, credentials: this.credentials },
        this.checkpointTimeout,
        request.signal,
      )
      if (this.closed) throw closedTransportError()
      return answer as CheckpointResponse
    } catch (err) {
      if (this.closed) throw closedTransportError()
      throw err
    } finally {
      this.inFlight.delete(request)
    }
  }

  /** Executes a registered read by name and returns its rows. */
  async queryNamed(name: string, args?: Record<string, unknown>, readConcern?: ReadConcern): Promise<QueryResponse> {
    const response = await this.post<QueryResponse>(`/query/${encodeURIComponent(name)}`, {
      args: encodeTaggedValues(args),
      readConcern,
    })
    return { rows: decodeWireRowsInPlace(response.rows ?? []) as Record<string, unknown>[] }
  }

  /** Executes a registered write by name. */
  async executeNamed(
    name: string,
    args?: Record<string, unknown>,
    writeConcern?: WriteConcern,
  ): Promise<TransactionResponse> {
    return this.post<TransactionResponse>(`/execute/${encodeURIComponent(name)}`, {
      args: encodeTaggedValues(args),
      writeConcern,
    })
  }

  /** Throws a `RemoteError` with code `TRANSPORT_ERROR`, because live queries need the WebSocket transport. */
  async liveSubscribe(): Promise<RemoteSubscription> {
    throw new RemoteError(
      'TRANSPORT_ERROR',
      'Live queries require WebSocket transport. Create the client with { transport: "websocket" } to use them.',
    )
  }

  /** Throws a `RemoteError` with code `TRANSPORT_ERROR`, because change subscriptions need the WebSocket transport. */
  async subscribe(
    _table: string,
    _filter: Record<string, unknown> | undefined,
    _callback: (event: ChangeEvent) => void,
  ): Promise<RemoteSubscription> {
    throw new RemoteError(
      'TRANSPORT_ERROR',
      'Subscriptions require WebSocket transport. Create the client with { transport: "websocket" } to use real-time subscriptions.',
    )
  }

  /**
   * Closes the transport. A request still in flight and every later request throw a
   * `RemoteError` with code `TRANSPORT_ERROR`.
   */
  close(): void {
    this.closed = true
    for (const request of this.inFlight) {
      request.abort()
    }
    this.inFlight.clear()
  }

  private async post<T>(path: string, body: unknown): Promise<T> {
    if (this.closed) {
      throw closedTransportError()
    }

    const request = new AbortController()
    this.inFlight.add(request)
    try {
      return await this.send<T>(`${this.baseUrl}${path}`, body, request.signal)
    } finally {
      this.inFlight.delete(request)
    }
  }

  private async send<T>(url: string, body: unknown, signal: AbortSignal): Promise<T> {
    let response: Response
    try {
      response = await fetch(url, {
        method: 'POST',
        headers: this.headers,
        body: JSON.stringify(body),
        credentials: this.credentials,
        signal,
      })
    } catch (err) {
      if (this.closed) throw closedTransportError()
      throw new RemoteError(
        'CONNECTION_ERROR',
        `Failed to connect to ${url}: ${err instanceof Error ? err.message : String(err)}`,
      )
    }

    let data: unknown
    try {
      data = await response.json()
    } catch {
      if (this.closed) throw closedTransportError()
      throw new RemoteError('INVALID_RESPONSE', `Server returned non-JSON response (HTTP ${response.status})`)
    }
    if (this.closed) throw closedTransportError()

    if (data === null || typeof data !== 'object' || Array.isArray(data)) {
      throw new RemoteError(
        'INVALID_RESPONSE',
        `Server returned a JSON value that is not an object (HTTP ${response.status})`,
      )
    }

    if (!response.ok) {
      const errorData = data as ErrorResponse
      throw new RemoteError(
        errorData.error?.code ?? 'UNKNOWN_ERROR',
        errorData.error?.message ?? `HTTP ${response.status}`,
      )
    }

    return data as T
  }
}

function closedTransportError(): RemoteError {
  return new RemoteError('TRANSPORT_ERROR', 'Transport is closed')
}
