import type { SQLiteConnection } from '../../core/driver/types.js'
import type { ExecutionDeadline } from '../../core/execution-deadline.js'
import { Transaction } from '../../core/transaction.js'
import type { ExecuteResult, Params } from '../../core/types.js'
import { ReplicationError } from '../errors.js'
import { type ReplicatedSchemaChange, replicatedSchemaChangeOf } from './schema-statement.js'

/**
 * Holds the call through which {@link ReplicationTransaction} hands each schema change to `LocalExecutor`, which runs
 * the change and logs it for replicas inside the same transaction, so that SQLite rolls both back if the caller's
 * callback throws.
 */
export interface ReplicationTransactionHooks {
  runSchemaChange(
    planned: ReplicatedSchemaChange,
    execute: (statement: string) => Promise<ExecuteResult>,
  ): Promise<ExecuteResult>
}

/**
 * Gives the callback of `ReplicationEngine.transaction(fn)` a {@link Transaction} that records DDL for replication.
 *
 * `query` behaves as it does on the base class. `execute` throws a
 * `ReplicationError` for a schema change that replicas cannot replay, before
 * SQLite runs it, and hands every schema change on the replication allowlist to
 * the `runSchemaChange` hook, which runs it and logs it inside the same
 * transaction. `executeBatch` throws a `ReplicationError` for any schema change.
 *
 * Because the class extends `Transaction`, it keeps the private
 * `_lastInsertRowId` field that TypeScript compares structurally, so a
 * callback typed as `(tx: Transaction) => Promise<T>` accepts it.
 */
export class ReplicationTransaction extends Transaction {
  constructor(
    txConn: SQLiteConnection,
    private readonly hooks: ReplicationTransactionHooks,
    readonly executionDeadline: ExecutionDeadline | null = null,
  ) {
    super(txConn)
    this.withDeadline(executionDeadline)
  }

  async execute(sql: string, params?: Params): Promise<ExecuteResult> {
    this.assertOpen()
    const planned = replicatedSchemaChangeOf(sql)
    if (planned === null) return super.execute(sql, params)
    return this.hooks.runSchemaChange(planned, statement => super.execute(statement, params))
  }

  nested(conn: SQLiteConnection, deadline = this.executionDeadline): ReplicationTransaction {
    this.assertOpen()
    return new ReplicationTransaction(conn, this.hooks, deadline)
  }

  async executeBatch(sql: string, paramsBatch: Params[]): Promise<ExecuteResult[]> {
    this.assertOpen()
    if (replicatedSchemaChangeOf(sql) !== null) {
      throw new ReplicationError('DDL statements are not allowed via executeBatch inside a replication transaction')
    }
    return super.executeBatch(sql, paramsBatch)
  }
}
