import { runBulkLoad } from './bulk-load.js'
import { executeAllowingColumnDrop } from './cdc/column-drop.js'
import { applyDdlSideEffectsIfRelevant } from './cdc/ddl-handler.js'
import type { ConnectionPool } from './connection-pool.js'
import type { DatabaseCdcController } from './database-cdc.js'
import type { DatabaseObserver, TransactionOutcomes } from './database-observability.js'
import { type RowCounts, rowCountsOf } from './driver/row-counts.js'
import type { SQLiteConnection, SynchronousLevel } from './driver/types.js'
import { SirannonError } from './errors.js'
import { ExecutionDeadline, executionTimeoutOf } from './execution-deadline.js'
import { canGroupTransaction, type FailedWriteRowCounts, type GroupCommitter } from './group-committer.js'
import type { QueryOutcomeMeasure } from './metrics/collector.js'
import { withoutLateRowCounts } from './metrics/late-row-counts.js'
import { batchWriteOutcome, failedStatementOutcome, writeOutcome } from './metrics/outcomes.js'
import { StatementRecorder } from './metrics/statement-recorder.js'
import { executeBatch, executeBatchSummary, withoutRowCounts } from './query-executor.js'
import type { StatementMeter, Transaction } from './transaction.js'
import type { BulkLoadOptions, BulkLoadResult, ExecuteResult, Params, QueryOptions } from './types.js'
import type { WriteGate } from './worker/gate.js'
import type { WriterLock } from './writer-lock.js'
import {
  runInSavepoint,
  runTransactionStatement,
  runWriterTransaction,
  type WriterTransactionRunner,
} from './writer-transaction.js'

export interface DatabaseWriteDeps {
  pool: ConnectionPool
  writeGate: WriteGate
  writerLock: WriterLock
  groupCommitter: GroupCommitter
  cdc: DatabaseCdcController
  observer: DatabaseObserver
  synchronous: () => SynchronousLevel
  keepsLoadsDurable: () => boolean
  walMode: boolean
  capturesChangeLog: boolean
  executionTimeouts: boolean
}

function bulkLoadInsideTransaction(): SirannonError {
  return new SirannonError(
    'bulkLoad commits in a separate transaction at a relaxed synchronous level, so a call inside another transaction fails; call executeBatch on that transaction to write the rows',
    'BULK_LOAD_IN_TRANSACTION',
  )
}

function rethrowWithoutLateRowCounts(error: unknown): never {
  throw withoutLateRowCounts(error)
}

function groupedOutcomes(failed: FailedWriteRowCounts): TransactionOutcomes {
  return {
    succeeded: results => results.map(writeOutcome),
    failed: () => failed.statements?.map((counts: RowCounts) => ({ ...counts })) ?? [],
    failedLate: counts => counts.map(statement => (statement === undefined ? {} : { ...statement })),
  }
}

function transactionRunnerFor(held: boolean): WriterTransactionRunner {
  return held ? runInSavepoint : runWriterTransaction
}

function deadlineFor(limitMs: number | undefined, enclosing: ExecutionDeadline | null): ExecutionDeadline | null {
  return limitMs === undefined && enclosing === null ? null : new ExecutionDeadline(limitMs, enclosing)
}

export class DatabaseWriteController {
  constructor(private readonly deps: DatabaseWriteDeps) {}

  execute(sql: string, params?: Params, options?: QueryOptions): Promise<ExecuteResult> {
    const { observer, writeGate } = this.deps
    let limit: number | undefined
    try {
      limit = this.executionTimeoutOf(options)
    } catch (err) {
      return Promise.reject(err)
    }
    if (!observer.observesQueries) {
      const unobserved = this.refusedCaller() ?? writeGate.run(() => this.submitWrite(sql, params, limit))
      return unobserved.then(withoutRowCounts)
    }
    const failed: FailedWriteRowCounts = {}
    return observer
      .withQueryHooks(
        sql,
        params,
        options,
        () =>
          this.refusedCaller() ??
          writeGate.run(() =>
            observer.track(
              sql,
              () => this.submitWrite(sql, params, limit, failed),
              writeOutcome,
              error => failed.statements?.[0] ?? failedStatementOutcome(error),
            ),
          ),
      )
      .then(withoutRowCounts)
  }

  executeBatch(sql: string, paramsBatch: Params[], options?: QueryOptions): Promise<ExecuteResult[]> {
    const { observer, writeGate, writerLock, pool } = this.deps
    let limit: number | undefined
    try {
      limit = this.executionTimeoutOf(options)
    } catch (err) {
      return Promise.reject(err)
    }
    const held = writerLock.isHeld()
    const runInTransaction = transactionRunnerFor(held)
    const enclosing = held ? writerLock.callbackDeadline() : null
    return observer
      .withQueryHooks(
        sql,
        undefined,
        options,
        () =>
          this.refusedCaller() ??
          writeGate.run(() =>
            writerLock.run(() => {
              const deadline = deadlineFor(limit, enclosing)
              return this.runInTransaction(
                pool.acquireWriter(),
                sql,
                txConn =>
                  executeAllowingColumnDrop(this.deps.cdc.changeTracker, txConn, sql, () =>
                    deadline === null
                      ? executeBatch(txConn, sql, paramsBatch)
                      : deadline.run(timeLimitMs => executeBatch(txConn, sql, paramsBatch, timeLimitMs)),
                  ),
                batchWriteOutcome,
                runInTransaction,
                deadline,
              )
            }),
          ),
      )
      .then(results => results.map(withoutRowCounts))
  }

  bulkLoad(sql: string, paramsBatch: Params[], options?: BulkLoadOptions): Promise<BulkLoadResult> {
    const { observer, writeGate, writerLock, pool, synchronous, walMode, capturesChangeLog } = this.deps
    return observer.withQueryHooks(sql, undefined, undefined, () => {
      if (writerLock.isHeld()) return Promise.reject(bulkLoadInsideTransaction())
      let limit: number | undefined
      try {
        limit = this.executionTimeoutOf(options)
      } catch (err) {
        return Promise.reject(err)
      }
      const refused = this.refusedCaller()
      if (refused !== null) return refused
      return writeGate.run(() =>
        writerLock.run(async () => {
          const writer = pool.acquireWriter()
          const summary = await runBulkLoad({
            writer,
            configuredSynchronous: synchronous(),
            keepsConfiguredLevel: this.deps.keepsLoadsDurable(),
            walMode,
            durability: options?.durability,
            checkpoint: options?.checkpoint ?? true,
            capturesChangeLog,
            loadRows: () => {
              const deadline = deadlineFor(limit, null)
              return this.runInTransaction(
                writer,
                sql,
                txConn =>
                  executeAllowingColumnDrop(this.deps.cdc.changeTracker, txConn, sql, () =>
                    deadline === null
                      ? executeBatchSummary(txConn, sql, paramsBatch)
                      : deadline.run(timeLimitMs => executeBatchSummary(txConn, sql, paramsBatch, timeLimitMs)),
                  ),
                writeOutcome,
                runWriterTransaction,
                deadline,
              )
            },
            restoreBeforeNextWrite: restore => writerLock.repairBeforeNextHold(restore),
          })
          return { rowsLoaded: summary.rowsLoaded, changes: summary.changes }
        }),
      )
    })
  }

  executeTransaction(
    statements: readonly { sql: string; params?: Params }[],
    options?: QueryOptions,
  ): Promise<ExecuteResult[]> {
    const { observer, writeGate, writerLock, groupCommitter } = this.deps
    let limit: number | undefined
    try {
      limit = this.executionTimeoutOf(options)
    } catch (err) {
      return Promise.reject(err)
    }
    const refused = this.refusedCaller()
    if (refused !== null) return refused
    const owned = statements.map(statement => ({ sql: statement.sql, params: statement.params }))
    if (limit === undefined && canGroupTransaction(owned) && !writerLock.isHeld()) {
      const failed: FailedWriteRowCounts = {}
      const run = () => writeGate.run(() => groupCommitter.submitTransaction(owned, failed))
      const results = observer.observesQueries
        ? observer.withTransactionHooks(owned, run, groupedOutcomes(failed))
        : run()
      return results.then(written => written.map(withoutRowCounts))
    }

    const recorder = new StatementRecorder()
    const run = () => this.runStatementsAlone(owned, recorder, limit)
    if (!observer.observesQueries) return run()
    return observer.withTransactionHooks(owned, run, recorder.transactionOutcomes())
  }

  transaction<T>(fn: (tx: Transaction) => Promise<T>, options?: QueryOptions): Promise<T> {
    let limit: number | undefined
    try {
      limit = this.executionTimeoutOf(options)
    } catch (err) {
      return Promise.reject(err)
    }
    return this.refusedCaller() ?? this.runTransaction(fn, this.deps.observer.meter, true, limit)
  }

  drain(): Promise<void> {
    return this.deps.groupCommitter.drain()
  }

  private executionTimeoutOf(options: QueryOptions | BulkLoadOptions | undefined): number | undefined {
    return executionTimeoutOf(options, this.deps.executionTimeouts)
  }

  private submitWrite(
    sql: string,
    params: Params | undefined,
    limit: number | undefined,
    failed?: FailedWriteRowCounts,
  ): Promise<ExecuteResult> {
    const { writerLock, groupCommitter } = this.deps
    if (!writerLock.isHeld()) {
      if (limit === undefined) return groupCommitter.submit(sql, params, failed)
      return groupCommitter.runTimed(sql, params, () => new ExecutionDeadline(limit))
    }
    const enclosing = writerLock.callbackDeadline()
    if (limit === undefined && enclosing === null) return groupCommitter.runUngrouped(sql, params)
    return groupCommitter.runTimed(sql, params, () => new ExecutionDeadline(limit, enclosing))
  }

  private refusedCaller(): Promise<never> | null {
    const refusal = this.deps.writerLock.callerRefusal()
    return refusal === null ? null : Promise.reject(refusal)
  }

  private runTransaction<T>(
    fn: (tx: Transaction) => Promise<T>,
    meter: StatementMeter | null,
    callsApplication: boolean,
    limit: number | undefined,
  ): Promise<T> {
    const { writeGate, writerLock, pool, cdc } = this.deps
    const held = writerLock.isHeld()
    const runInTransaction = transactionRunnerFor(held)
    const enclosing = held ? writerLock.callbackDeadline() : null
    const hold = (deadline: ExecutionDeadline | null) =>
      cdc.runTransaction(pool.acquireWriter(), fn, meter, runInTransaction, deadline)
    if (!callsApplication) return writeGate.run(() => writerLock.run(() => hold(deadlineFor(limit, enclosing))))
    return writeGate.run(() => writerLock.runCallback(hold, () => new ExecutionDeadline(limit, enclosing)))
  }

  private runStatementsAlone(
    statements: readonly { sql: string; params?: Params }[],
    recorder: StatementRecorder,
    limit: number | undefined,
  ): Promise<ExecuteResult[]> {
    return this.runTransaction(
      async tx => {
        const results: ExecuteResult[] = new Array(statements.length)
        for (let i = 0; i < statements.length; i++) {
          results[i] = await tx.execute(statements[i].sql, statements[i].params)
        }
        return results
      },
      recorder,
      false,
      limit,
    )
  }

  private async runInTransaction<T>(
    writer: SQLiteConnection,
    sql: string,
    run: (txConn: SQLiteConnection) => Promise<T>,
    measure: QueryOutcomeMeasure<T>,
    runInTransaction: WriterTransactionRunner,
    deadline: ExecutionDeadline | null,
  ): Promise<T> {
    const { observer, cdc } = this.deps
    let countsBeforeCommit: RowCounts | undefined
    const result = await observer.track(
      sql,
      () =>
        runInTransaction(writer, async txConn => {
          const opening = cdc.openStamps(txConn, runInTransaction)
          if (opening !== null) await opening.catch(rethrowWithoutLateRowCounts)
          const value = await runTransactionStatement(txConn, () => run(txConn))
          countsBeforeCommit = rowCountsOf(measure(value))
          const stamping = cdc.applyStamps(txConn, runInTransaction)
          if (stamping !== null) await stamping.catch(rethrowWithoutLateRowCounts)
          deadline?.remainingMs()
          return value
        }),
      measure,
      error => countsBeforeCommit ?? failedStatementOutcome(error),
    )
    await applyDdlSideEffectsIfRelevant(cdc.changeTracker, writer, sql)
    return result
  }
}
