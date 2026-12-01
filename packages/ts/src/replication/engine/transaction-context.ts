import { AsyncLocalStorage } from 'node:async_hooks'
import type { SQLiteConnection } from '../../core/driver/types.js'
import type { Transaction } from '../../core/transaction.js'
import { runInSavepoint } from '../../core/writer-transaction.js'
import type { ReplicationEngine } from './engine.js'
import type { PrimarySchemaWrite } from './primary-schema.js'
import type { ReplicationTransaction } from './replication-transaction.js'

interface Scope {
  engine: ReplicationEngine
  tx: ReplicationTransaction
  schema: PrimarySchemaWrite
  queue: Promise<unknown>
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
  const scope: Scope = { engine, conn, tx, schema, queue: Promise.resolve(), active: true }
  return local.run(scope, async () => {
    try {
      const value = await fn(tx)
      await scope.queue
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

export function joinTransaction<T>(scope: Scope, fn: (tx: Transaction) => Promise<T>): Promise<T> {
  const next = scope.queue.then(async () => {
    const nested = scope.tx.nested(scope.conn)
    const undo = scope.schema.savepoint()
    try {
      return await runInSavepoint(scope.conn, conn => withTransaction(scope.engine, conn, nested, scope.schema, fn))
    } catch (error) {
      undo()
      throw error
    } finally {
      nested.end()
    }
  })
  scope.queue = next.catch(() => undefined)
  return next
}
