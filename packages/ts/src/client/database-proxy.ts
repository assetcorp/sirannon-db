import type { LiveQuery, LiveQueryOptions } from '../core/live/types.js'
import type { OperationArguments, OperationRef } from '../core/operation-registry.js'
import type {
  BulkLoadDurability,
  BulkLoadResult,
  Params,
  QueryOptions,
  QueryWithColumnsOptions,
  QueryWithColumnsResult,
  ReadConcern,
  WriteConcern,
} from '../core/types.js'
import type { CheckpointResponse } from '../server/checkpoint-protocol.js'
import type { ExecuteResponse, StatementResponse } from '../server/protocol.js'
import { checkpointResponseFrom } from './checkpoint-answer.js'
import { COLUMN_READS_UNSUPPORTED_MESSAGE, columnQueryRequest } from './column-answers.js'
import type { LoadAllOptions } from './load-all-options.js'
import { RemoteLiveQuery } from './remote-live-query.js'
import { decodeStatementResults, type RemoteTransaction, runRemoteTransaction } from './remote-transaction.js'
import type { ServerCapabilityCheck } from './server-capabilities.js'
import { closedDatabaseError, sqlAccepted } from './sql-acceptance.js'
import { RemoteSubscriptionBuilderImpl } from './subscription.js'
import type { RemoteSubscriptionBuilder, Transport } from './types.js'
import { RemoteError } from './types.js'

const DEFAULT_LOAD_BATCH_SIZE = 1000

export const READ_CONCERN_UNSUPPORTED_MESSAGE =
  'This transport does not carry a per-read concern to the server. Use the HTTP transport for a per-call readConcern, or set the client-wide readConcern that topology routing applies when choosing a node.'

export type { LoadAllOptions } from './load-all-options.js'

function isAsyncIterable<T>(value: Iterable<T> | AsyncIterable<T>): value is AsyncIterable<T> {
  return typeof (value as AsyncIterable<T>)[Symbol.asyncIterator] === 'function'
}

/**
 * A handle to one database on a sirannon-db server. Its async methods match
 * the core `Database` query methods and send each request through the
 * configured transport.
 *
 * @public
 */
export class RemoteDatabase {
  private readonly lifetime = new AbortController()

  constructor(
    /**
     * The identifier of the database on the server.
     */
    readonly id: string,
    private readonly transport: Transport,
    private readonly capabilities: ServerCapabilityCheck,
    private readonly onDispose?: () => void,
  ) {}

  /**
   * Sends a read to the server and returns its rows.
   *
   * @param sql - The statement to execute, which the client sends only to a server that accepts SQL.
   * @param params - The values to bind to the statement, by name or by position.
   * @param options - The read concern for this statement.
   * @returns The rows that the server returns.
   */
  async query<T = Record<string, unknown>>(sql: string, params?: Params, options?: QueryOptions): Promise<T[]>
  /**
   * Executes a registered read by name and returns its rows.
   *
   * @param operation - A reference to the registered read, typed with its arguments and rows.
   * @param args - The arguments that the read takes.
   * @param options - The read concern for this statement.
   * @returns The rows that the server returns.
   */
  async query<Args, Row>(operation: OperationRef<Args, Row>, args: Args, options?: QueryOptions): Promise<Row[]>
  async query(
    operation: string | OperationRef<unknown, unknown>,
    params?: Params,
    options?: QueryOptions,
  ): Promise<unknown[]> {
    this.assertReadConcernReaches(options?.readConcern)

    if (typeof operation !== 'string') {
      const named = await this.transport.queryNamed(
        operation.name,
        params as OperationArguments | undefined,
        options?.readConcern,
      )
      return named.rows
    }
    await this.assertSqlAccepted()
    const response = await this.transport.query(operation, params, options?.readConcern)
    return response.rows
  }

  /**
   * Sends a read to the server and returns the name, declared type, and source of each result column, with each row
   * as an array of its values in column order.
   *
   * Two columns of the same name each keep their value. The server reads one row at a time and stops after
   * `maxRows` rows, or before the first row that would take the values past `maxBytes`, and `truncated` names the
   * limit that stopped it.
   *
   * @param sql - The statement to execute, which the client sends only to a server that accepts SQL.
   * @param params - The values to bind to the statement, by name or by position.
   * @param options - The read concern, and the `maxRows` and `maxBytes` limits.
   * @returns The columns, the rows, and the limit that stopped the read, or `null` when the answer holds every row.
   * @throws A `RemoteError` with `INVALID_ARGUMENT` for a limit that is not a non-negative safe integer, with
   * `TRANSPORT_ERROR` on a transport that sends no columns read, and with `INVALID_RESPONSE` for a malformed answer.
   */
  async queryWithColumns(
    sql: string,
    params?: Params,
    options?: QueryWithColumnsOptions,
  ): Promise<QueryWithColumnsResult> {
    this.assertReadConcernReaches(options?.readConcern)
    const request = columnQueryRequest(options)
    await this.assertSqlAccepted()
    if (!this.transport.queryWithColumns) throw new RemoteError('TRANSPORT_ERROR', COLUMN_READS_UNSUPPORTED_MESSAGE)
    return this.transport.queryWithColumns(sql, params, request)
  }

  private assertSqlAccepted(): Promise<void> {
    return sqlAccepted(this.lifetime.signal, this.capabilities)
  }

  private assertReadConcernReaches(readConcern: ReadConcern | undefined): void {
    if (readConcern === undefined || this.transport.carriesReadConcern === true) return
    throw new RemoteError('INVALID_ARGUMENT', READ_CONCERN_UNSUPPORTED_MESSAGE)
  }

  /**
   * Sends one write to the server.
   *
   * @param sql - The statement to execute, which the client sends only to a server that accepts SQL.
   * @param params - The values to bind to the statement, by name or by position.
   * @returns How many rows changed, and the last inserted row id.
   */
  async execute(sql: string, params?: Params): Promise<ExecuteResponse>
  /**
   * Executes a registered write by name.
   *
   * @param operation - A reference to the registered write, typed with its arguments.
   * @param args - The arguments that the write takes.
   * @param writeConcern - The acknowledgements that the server waits for before it confirms the write.
   * @returns One result for each statement that the operation executes.
   */
  async execute<Args>(
    operation: OperationRef<Args, unknown>,
    args: Args,
    writeConcern?: WriteConcern,
  ): Promise<ExecuteResponse[]>
  async execute(
    operation: string | OperationRef<unknown, unknown>,
    params?: Params,
    writeConcern?: WriteConcern,
  ): Promise<ExecuteResponse | ExecuteResponse[]> {
    if (typeof operation !== 'string') {
      const named = await this.transport.executeNamed(
        operation.name,
        params as OperationArguments | undefined,
        writeConcern,
      )
      return named.results
    }
    await this.assertSqlAccepted()
    return this.transport.execute(operation, params)
  }

  /**
   * Opens a live query on a registered read, and keeps its rows current as rows change in the tables that the read selects from.
   *
   * @param name - The name of the registered read.
   * @param args - The arguments that the read takes.
   * @param options - Options with `onError`, which receives the error when any listener on this query fails.
   * @returns The live query, which is already subscribed.
   */
  async live<T = Record<string, unknown>>(
    name: string,
    args?: OperationArguments,
    options?: LiveQueryOptions,
  ): Promise<LiveQuery<T>>
  /**
   * Opens a live query on a registered read, and keeps its rows current as rows change in the tables that the read selects from.
   *
   * @param operation - A reference to the registered read, typed with its arguments and rows.
   * @param args - The arguments that the read takes.
   * @param options - Options with `onError`, which receives the error when any listener on this query fails.
   * @returns The live query, which is already subscribed.
   */
  async live<Args, Row>(
    operation: OperationRef<Args, Row>,
    args: Args,
    options?: LiveQueryOptions,
  ): Promise<LiveQuery<Row>>
  async live(
    operation: string | OperationRef<unknown, unknown>,
    args?: OperationArguments,
    options?: LiveQueryOptions,
  ): Promise<LiveQuery<Record<string, unknown>>> {
    const name = typeof operation === 'string' ? operation : operation.name
    return RemoteLiveQuery.open(
      handlers =>
        this.transport.liveSubscribe(name, args, handlers, refresh => this.capabilities.registryDigest(refresh)),
      options?.onError,
    )
  }

  /**
   * Executes several statements as one atomic transaction and returns one result per statement, with the rows of
   * each statement that returns rows.
   *
   * The client sends the whole list in one request, and the server commits or rolls it back as a unit, with no round
   * trip between statements.
   *
   * @param statements - The statements, in order, each with its parameters.
   * @returns One result per statement, in order.
   */
  async transaction(statements: Array<{ sql: string; params?: Params }>): Promise<StatementResponse[]>
  /**
   * Calls a function inside one interactive transaction on the server, and commits when the function resolves or
   * rolls back when it rejects, as `Database.transaction` does for an embedded database.
   *
   * Each statement through `tx` takes one round trip, and the server holds the database's writer until the commit.
   * The server rolls the transaction back when the socket closes, after its idle limit, or past its total limit, and
   * the next call through `tx` fails with `CONNECTION_ERROR`, `TRANSACTION_IDLE_TIMEOUT`, or `TRANSACTION_TIMEOUT`.
   * Calls from one client wait for each other, because the server holds one transaction per socket.
   *
   * @param fn - The function to call with the transaction, which executes its statements through it.
   * @param options - The write concern that the commit waits for.
   * @returns What the function returns.
   * @throws A `RemoteError` with `TRANSPORT_ERROR` on the HTTP transport, which holds no socket open.
   */
  async transaction<T>(
    fn: (tx: RemoteTransaction) => Promise<T>,
    options?: Pick<QueryOptions, 'writeConcern'>,
  ): Promise<T>
  async transaction<T>(
    work: Array<{ sql: string; params?: Params }> | ((tx: RemoteTransaction) => Promise<T>),
    options?: Pick<QueryOptions, 'writeConcern'>,
  ): Promise<StatementResponse[] | T> {
    await this.assertSqlAccepted()
    if (typeof work === 'function') return runRemoteTransaction(this.transport, work, options?.writeConcern)
    const response = await this.transport.transaction(work)
    return decodeStatementResults(response.results)
  }

  /**
   * Executes the same statement once for each parameter set, in one atomic transaction that commits with one fsync,
   * and returns one result per parameter set, in order, with the rows of each execution when the statement returns
   * rows. Use it for a burst of writes with the same shape, such as an import, that must all commit or all roll back.
   */
  async batch(sql: string, paramsBatch: Params[], writeConcern?: WriteConcern): Promise<StatementResponse[]> {
    await this.assertSqlAccepted()
    const response = await this.transport.batch(sql, paramsBatch, writeConcern)
    return decodeStatementResults(response.results)
  }

  /**
   * Loads a whole dataset through one statement in requests of `batchSize` rows,
   * and asks the server to perform the fsyncing WAL checkpoint once, after the final
   * batch. The server restores the configured durability after every batch, so an
   * import that stops partway leaves the writer at its configured level. Use this
   * in place of {@link RemoteDatabase.load} for anything larger than one request,
   * because it sets the `checkpoint` flag itself.
   *
   * It accepts a synchronous or asynchronous iterable of parameter sets, so rows can
   * stream from a file or the network while the client holds at most two batches in
   * memory. It returns the total number of rows loaded and changes applied.
   *
   * ```ts
   * const summary = await db.loadAll(
   *   'INSERT INTO events (id, payload) VALUES (?, ?)',
   *   rowStream,
   *   { batchSize: 5000, durability: 'off' },
   * )
   * ```
   */
  async loadAll(
    sql: string,
    rows: Iterable<Params> | AsyncIterable<Params>,
    options?: LoadAllOptions,
  ): Promise<BulkLoadResult> {
    const batchSize = options?.batchSize ?? DEFAULT_LOAD_BATCH_SIZE
    if (!Number.isInteger(batchSize) || batchSize <= 0) {
      throw new RemoteError('INVALID_ARGUMENT', 'loadAll batchSize must be a positive integer')
    }
    await this.assertSqlAccepted()
    const durability = options?.durability
    const total: BulkLoadResult = { rowsLoaded: 0, changes: 0 }

    const send = async (paramsBatch: Params[], checkpoint: boolean): Promise<void> => {
      const summary = await this.transport.load(sql, paramsBatch, durability, checkpoint)
      total.rowsLoaded += summary.rowsLoaded
      total.changes += summary.changes
    }

    let batch: Params[] = []
    let previous: Params[] | null = null
    const rotate = async (): Promise<void> => {
      if (previous !== null) await send(previous, false)
      previous = batch
      batch = []
    }

    if (isAsyncIterable(rows)) {
      for await (const row of rows) {
        batch.push(row)
        if (batch.length >= batchSize) await rotate()
      }
    } else {
      for (const row of rows) {
        batch.push(row)
        if (batch.length >= batchSize) await rotate()
      }
    }

    if (batch.length > 0) {
      if (previous !== null) await send(previous, false)
      await send(batch, true)
    } else if (previous !== null) {
      await send(previous, true)
    }

    return total
  }

  /**
   * Loads one batch of rows through one statement, while the server relaxes the
   * writer's durability for this call and restores it before the call resolves.
   * For a dataset that spans more than one request, use {@link RemoteDatabase.loadAll},
   * which sets the `checkpoint` flag itself.
   *
   * It returns the total number of rows loaded and changes applied. When you split
   * a dataset across many `load` calls yourself, pass `checkpoint: false` on every
   * call except the last, so that the server performs the fsyncing WAL checkpoint once
   * at the end. The server restores the configured durability after each call.
   */
  async load(
    sql: string,
    paramsBatch: Params[],
    durability?: BulkLoadDurability,
    checkpoint?: boolean,
  ): Promise<BulkLoadResult> {
    await this.assertSqlAccepted()
    return this.transport.load(sql, paramsBatch, durability, checkpoint)
  }

  /**
   * Checkpoints the database's write-ahead log on the server and reports whether
   * the checkpoint finished, as the core `Database.checkpoint` method does.
   *
   * The server serves this on its HTTP route only, so a client on the WebSocket
   * transport sends one HTTP request to the same server with the configured
   * `headers`. A topology-aware client sends it to the primary. On a database
   * that the server opened with backups, the server answers only once a turn of
   * the backup cycle ends, which can take as long as a full copy of the database,
   * so raise `requestTimeout` for a large database.
   *
   * @returns Whether a reader stopped the checkpoint, the frames left in the log, the frames that SQLite copied into the database file, and whether the log is empty afterwards.
   */
  async checkpoint(): Promise<CheckpointResponse> {
    if (this.lifetime.signal.aborted) throw closedDatabaseError()
    return checkpointResponseFrom(await this.transport.checkpoint())
  }

  /**
   * Returns a builder for a change subscription on one table.
   * Chain `.filter()` to narrow the events, then call `.subscribe()`
   * with a callback to start receiving change events.
   *
   * ```ts
   * const sub = await db
   *   .on('orders')
   *   .filter({ status: 'pending' })
   *   .subscribe(event => console.log(event))
   *
   * // Later:
   * sub.unsubscribe()
   * ```
   *
   * @param table - The name of the table.
   * @returns A builder that you narrow with a filter and then subscribe to.
   */
  on(table: string): RemoteSubscriptionBuilder {
    return new RemoteSubscriptionBuilderImpl(table, this.transport)
  }

  /**
   * Closes the transport for this database, so that every pending call and every later call fails with a
   * `RemoteError` whose code is `TRANSPORT_ERROR`, including a call that waits for the server's capability report.
   */
  close(): void {
    this.lifetime.abort()
    this.capabilities.close?.()
    this.transport.close()
    this.onDispose?.()
  }
}
