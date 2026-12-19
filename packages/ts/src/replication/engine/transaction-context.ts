import { AsyncLocalStorage } from 'node:async_hooks'
import type { SQLiteConnection } from '../../core/driver/types.js'
import { ExecutionDeadline, executionTimeoutOf } from '../../core/execution-deadline.js'
import { callWithTransaction, type Transaction } from '../../core/transaction.js'
import type { QueryOptions } from '../../core/types.js'
import { runInSavepoint, runTransactionStatement } from '../../core/writer-transaction.js'
import type { ReplicationEngine } from './engine.js'
import type { PrimarySchemaWrite } from './primary-schema.js'
import type { ReplicationTransaction } from './replication-transaction.js'
import { writeTarget } from './statement-operation.js'

interface Scope {
  engine: ReplicationEngine
  tx: ReplicationTransaction
  schema: PrimarySchemaWrite
  queue: Promise<unknown>
  joined: number
  conn: SQLiteConnection
  active: boolean
}
const local = new AsyncLocalStorage<Scope>()

export function withTransaction<T>(
  engine: ReplicationEngine,
  conn: SQLiteConnection,
  tx: ReplicationTransaction,
  schema: PrimarySchemaWrite,
  fn: (tx: Transaction) => Promise<T>,
): Promise<T> {
  const scope: Scope = { engine, conn, tx, schema, queue: Promise.resolve(), joined: 0, active: true }
  return local.run(scope, async () => {
    try {
      const value = await fn(tx)
      await scope.queue
      tx.executionDeadline.remainingMs()
      return value
    } finally {
      scope.active = false
      await scope.queue
    }
  })
}

export function activeTransaction(engine: ReplicationEngine) {
  const scope = local.getStore()
  return scope?.active && scope.engine === engine ? scope : undefined
}

/**
 * Returns the work that joined the transaction of `tx` through the database and is still running, when the caller
 * runs in the callback that received `tx`, so that a statement of `tx` waits for that work and never runs inside its
 * savepoint.
 *
 * @param tx - The transaction handle that is about to execute a statement.
 * @returns The promise that settles once the joined work settles, or `undefined` when no joined work is running.
 * @internal
 */
export function joinedWorkAhead(tx: ReplicationTransaction): Promise<unknown> | undefined {
  const scope = local.getStore()
  return scope?.active && scope.tx === tx && scope.joined > 0 ? scope.queue : undefined
}

function enqueue<T>(scope: Scope, work: () => Promise<T>): Promise<T> {
  scope.joined++
  const next = scope.queue.then(work)
  const settled = () => {
    scope.joined--
  }
  scope.queue = next.then(settled, settled)
  return next
}

export function joinTransaction<T>(
  scope: Scope,
  fn: (tx: Transaction) => Promise<T>,
  options?: QueryOptions,
): Promise<T> {
  return enqueue(scope, async () => {
    const limit =
      options?.executionTimeoutMs === undefined
        ? undefined
        : executionTimeoutOf(options, !!(await scope.conn.prepare('SELECT 1')).withTimeLimit)
    const deadline =
      limit === undefined ? scope.tx.executionDeadline : new ExecutionDeadline(limit, scope.tx.executionDeadline)
    const nested = scope.tx.nested(scope.conn, deadline)
    let undo: (() => void) | undefined
    try {
      return await runInSavepoint(scope.conn, conn => {
        undo = scope.schema.savepoint()
        return callWithTransaction(nested, handle => withTransaction(scope.engine, conn, handle, scope.schema, fn))
      })
    } catch (error) {
      undo?.()
      throw error
    } finally {
      nested.end()
    }
  })
}

/**
 * Executes one statement that the database receives from inside a transaction callback, in turn with the
 * transaction's other statements and through its capture check, and inside a savepoint when the statement can write,
 * so that a failure undoes only that statement's changes.
 *
 * @param scope - The transaction that the callback holds.
 * @param sql - The statement that `run` executes.
 * @param run - The call that executes the statement on the transaction's connection.
 * @returns What `run` returns.
 * @internal
 */
export function joinStatement<T>(scope: Scope, sql: string, run: () => Promise<T>): Promise<T> {
  const inTurn = () => runTransactionStatement(scope.conn, () => scope.tx.check(sql, run))
  return enqueue(scope, async () => {
    if (writeTarget(sql) === null) return inTurn()
    let undo: (() => void) | undefined
    try {
      return await runInSavepoint(scope.conn, () => {
        undo = scope.schema.savepoint()
        return inTurn()
      })
    } catch (error) {
      undo?.()
      throw error
    }
  })
}
