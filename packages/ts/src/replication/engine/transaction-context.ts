import { AsyncLocalStorage } from 'node:async_hooks'
import type { SQLiteConnection } from '../../core/driver/types.js'
import type { Transaction } from '../../core/transaction.js'
import { runInSavepoint } from '../../core/writer-transaction.js'
import type { ReplicationEngine } from './engine.js'

interface Scope {
  engine: ReplicationEngine
  tx: Transaction
  conn: SQLiteConnection
  active: boolean
}
const local = new AsyncLocalStorage<Scope>()

/** Calls application code inside the transaction that also receives calls through its database handle.
 * @param engine - The group that owns the transaction.
 * @param conn - The writer inside the transaction.
 * @param tx - The replication-aware transaction handle.
 * @param fn - The application's callback.
 * @returns The callback's result.
 * @internal
 */
export function withTransaction<T>(
  engine: ReplicationEngine,
  conn: SQLiteConnection,
  tx: Transaction,
  fn: (tx: Transaction) => Promise<T>,
): Promise<T> {
  const scope = { engine, conn, tx, active: true }
  return local.run(scope, async () => {
    try {
      return await fn(tx)
    } finally {
      scope.active = false
    }
  })
}

/** Returns the caller's open transaction for this group.
 * @param engine - The database group.
 * @returns The transaction or undefined outside its callback.
 * @internal
 */
export function activeTransaction(engine: ReplicationEngine) {
  const scope = local.getStore()
  return scope?.active && scope.engine === engine ? scope : undefined
}

/** Executes a nested database call inside a savepoint of its caller's replication transaction.
 * @param scope - The transaction that the caller holds.
 * @param fn - The nested work.
 * @returns Its result after the savepoint is released.
 * @internal
 */
export function joinTransaction<T>(scope: Scope, fn: (tx: Transaction) => Promise<T>): Promise<T> {
  return runInSavepoint(scope.conn, () => fn(scope.tx))
}
