import { encodeWireRowsInPlace } from '../core/cdc/encoding.js'
import { SirannonError } from '../core/errors.js'
import type { Transaction } from '../core/transaction.js'
import type { Params, QueryOptions, ServerExecutionTarget } from '../core/types.js'
import { type StatementResponse, toExecuteResponse } from './protocol.js'
import { statementShape } from './statement-shape.js'

const LAST_INSERT_ROWID_SQL = 'SELECT last_insert_rowid() AS id'
const LOCAL_TRANSACTION_REFUSED = 'TOPOLOGY_ERROR'

/**
 * One statement of a transaction, with its decoded parameters.
 *
 * @internal
 */
export interface BoundStatement {
  /** The statement to execute. */
  sql: string
  /** The values to bind to it. */
  params?: Params
}

/**
 * Executes one statement inside an open transaction and returns its result, with its rows encoded for the wire when
 * it produces rows.
 *
 * @param tx - The open transaction.
 * @param sql - The statement to execute.
 * @param params - The values to bind to it.
 * @returns The change count, the last inserted row id, and the rows of a statement that produces rows.
 * @internal
 */
export async function runStatement(tx: Transaction, sql: string, params?: Params): Promise<StatementResponse> {
  const shape = statementShape(sql)
  if (!shape.producesRows) return toExecuteResponse(await tx.execute(sql, params))
  const rows = encodeWireRowsInPlace(await tx.query<Record<string, unknown>>(sql, params)) as Record<string, unknown>[]
  if (!shape.writes) return { changes: 0, lastInsertRowId: 0, rows }
  const [last] = await tx.query<{ id: number | bigint }>(LAST_INSERT_ROWID_SQL)
  return { ...toExecuteResponse({ changes: rows.length, lastInsertRowId: last?.id ?? 0 }), rows }
}

/**
 * Executes a list of statements in one transaction and returns one result per statement, with the rows of every
 * statement that produces rows.
 *
 * A list in which no statement produces rows goes through the target's `executeTransaction` when it has one, so that
 * the list can share a commit with other writers. A node that cannot run the transaction itself, such as a replica
 * that forwards writes to the primary, sends the list through `executeTransaction` too, and its results carry no rows.
 *
 * @param target - The database or the replication target that executes the statements.
 * @param statements - The statements, in order.
 * @param options - The write concern of the transaction.
 * @returns One result per statement, in order.
 * @internal
 */
export async function runStatementList(
  target: ServerExecutionTarget,
  statements: readonly BoundStatement[],
  options?: QueryOptions,
): Promise<StatementResponse[]> {
  const executeTransaction = target.executeTransaction?.bind(target)
  const producesRows = statements.some(statement => statementShape(statement.sql).producesRows)
  if (!producesRows && executeTransaction) return (await executeTransaction(statements, options)).map(toExecuteResponse)
  try {
    return await target.transaction(async tx => {
      const results: StatementResponse[] = []
      for (const statement of statements) results.push(await runStatement(tx, statement.sql, statement.params))
      return results
    }, options)
  } catch (err) {
    if (!executeTransaction || !(err instanceof SirannonError) || err.code !== LOCAL_TRANSACTION_REFUSED) throw err
    return (await executeTransaction(statements, options)).map(toExecuteResponse)
  }
}

/**
 * Executes one statement once for each parameter set in one transaction, and returns one result per set, with the
 * rows of each execution when the statement produces rows.
 *
 * @param target - The database or the replication target that executes the statement.
 * @param sql - The statement.
 * @param paramsBatch - One parameter set per execution.
 * @param options - The write concern of the transaction.
 * @returns One result per parameter set, in order.
 * @internal
 */
export async function runBatch(
  target: ServerExecutionTarget,
  sql: string,
  paramsBatch: Params[],
  options?: QueryOptions,
): Promise<StatementResponse[]> {
  if (!statementShape(sql).producesRows) {
    return (await target.transaction(tx => tx.executeBatch(sql, paramsBatch), options)).map(toExecuteResponse)
  }
  return target.transaction(async tx => {
    const results: StatementResponse[] = []
    for (const params of paramsBatch) results.push(await runStatement(tx, sql, params))
    return results
  }, options)
}
