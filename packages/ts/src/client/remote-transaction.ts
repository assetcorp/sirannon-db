import { decodeWireRowsInPlace } from '../core/cdc/encoding.js'
import type { Params, WriteConcern } from '../core/types.js'
import type { ExecuteResponse, StatementResponse } from '../server/protocol.js'
import type { TransactionChannel, Transport } from './types.js'
import { RemoteError } from './types.js'

export const INTERACTIVE_TRANSACTIONS_UNSUPPORTED =
  'Interactive transactions need the WebSocket transport, because the server holds each one open on the socket that began it'

/**
 * Returns statement results with the rows of each statement decoded from their wire encoding.
 *
 * @param results - The results that the server sent for a statement list or a batch.
 * @returns The same results, decoded in place.
 * @internal
 */
export function decodeStatementResults(results: StatementResponse[]): StatementResponse[] {
  for (const result of results) {
    if (Array.isArray(result.rows)) decodeWireRowsInPlace(result.rows)
  }
  return results
}

/**
 * Executes statements inside one interactive transaction on the server; the client passes it to the function that
 * you give `RemoteDatabase.transaction`.
 *
 * The server holds the database's writer while the transaction is open, so other writers wait. It rolls the
 * transaction back when the socket closes, when no statement arrives for its idle limit, 5 seconds by default, or
 * when the transaction stays open past its total limit, 15 seconds by default. Once the function returns or throws,
 * the transaction refuses every further call with `TRANSACTION_CLOSED`.
 *
 * @public
 */
export class RemoteTransaction {
  private ended = false

  /** @internal */
  constructor(private readonly channel: TransactionChannel) {}

  /**
   * Executes a statement inside the transaction and returns its rows.
   *
   * @param sql - The statement to execute.
   * @param params - The values to bind to the statement, by name or by position.
   * @returns The rows that the statement returns, which is none for a statement without a result set.
   * @throws A `RemoteError` with `TRANSACTION_CLOSED` once the transaction has ended, with `TRANSACTION_IDLE_TIMEOUT`
   * or `TRANSACTION_TIMEOUT` once the server has rolled it back, and with `CONNECTION_ERROR` once the socket that holds
   * it has closed.
   */
  async query<T = Record<string, unknown>>(sql: string, params?: Params): Promise<T[]> {
    const response = await this.statement(sql, params)
    return (response.rows ?? []) as T[]
  }

  /**
   * Executes a write inside the transaction.
   *
   * @param sql - The statement to execute.
   * @param params - The values to bind to the statement, by name or by position.
   * @returns How many rows changed, and the last inserted row id.
   * @throws A `RemoteError` with the same codes as {@link RemoteTransaction.query}.
   */
  async execute(sql: string, params?: Params): Promise<ExecuteResponse> {
    const { changes, lastInsertRowId } = await this.statement(sql, params)
    return { changes, lastInsertRowId }
  }

  /** @internal */
  end(): void {
    this.ended = true
  }

  private async statement(sql: string, params: Params | undefined): Promise<StatementResponse> {
    if (this.ended) {
      throw new RemoteError(
        'TRANSACTION_CLOSED',
        'This transaction has ended, so it executes no further statements; execute them in a new transaction',
      )
    }
    const response = await this.channel.statement(sql, params)
    if (Array.isArray(response.rows)) decodeWireRowsInPlace(response.rows)
    return response
  }
}

/**
 * Opens an interactive transaction through `transport`, calls `fn` with it, and commits when `fn` resolves or rolls
 * back when it rejects.
 *
 * @param transport - The transport of the remote database.
 * @param fn - The function that executes the transaction's statements.
 * @param writeConcern - The acknowledgements that the server waits for before it confirms the commit.
 * @returns What `fn` returns.
 * @internal
 */
export async function runRemoteTransaction<T>(
  transport: Transport,
  fn: (tx: RemoteTransaction) => Promise<T>,
  writeConcern: WriteConcern | undefined,
): Promise<T> {
  if (!transport.beginTransaction) throw new RemoteError('TRANSPORT_ERROR', INTERACTIVE_TRANSACTIONS_UNSUPPORTED)
  const channel = await transport.beginTransaction(writeConcern)
  const tx = new RemoteTransaction(channel)
  let value: T
  try {
    value = await fn(tx)
  } catch (err) {
    tx.end()
    await channel.rollback().catch(() => {})
    throw err
  }
  tx.end()
  await channel.commit()
  return value
}
