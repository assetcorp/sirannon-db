import { randomUUID } from 'node:crypto'
import type { SQLiteConnection } from '../../core/driver/types.js'
import { ExecutionDeadline, executionTimeoutOf } from '../../core/execution-deadline.js'
import { canGroupTransaction } from '../../core/group-committer.js'
import { batchWriteOutcome, failedStatementOutcome, writeOutcome } from '../../core/metrics/outcomes.js'
import { StatementRecorder } from '../../core/metrics/statement-recorder.js'
import { execute, withoutRowCounts } from '../../core/query-executor.js'
import type { Transaction } from '../../core/transaction.js'
import type { ExecuteResult, Params, QueryOptions, WriteConcern } from '../../core/types.js'
import { runWriterTransaction } from '../../core/writer-transaction.js'
import { replicatesPages } from '../coordinator/page-record.js'
import { ReplicationError } from '../errors.js'
import { commitReplicatedWrite } from '../node/pooled-writer.js'
import type { ForwardedTransactionResult } from '../types.js'
import { resolveWriteConcern } from './coordinator-authority.js'
import type { ReplicationEngine } from './engine.js'
import { noteAssignedSeq } from './in-sync-lag.js'
import { PrimarySchemaWrite, PrimaryTriggerGuards } from './primary-schema.js'
import { ReplicationTransaction, type ReplicationTransactionHooks } from './replication-transaction.js'
import { replicatedSchemaChangeOf } from './schema-statement.js'
import { allowsForwardedStatement } from './statement-operation.js'
import { ensurePrimaryTermStart } from './term-history.js'
import { activeTransaction, joinTransaction, withTransaction } from './transaction-context.js'
import { refreshTriggersAfterDdl } from './trigger-refresh.js'
import { waitForWriteConcern } from './write-concern.js'

/**
 * Executes a write on this node and stamps the changes that it makes into the replication log inside the same SQLite
 * transaction.
 *
 * @internal
 */
export class LocalExecutor {
  private readonly triggerGuards = new PrimaryTriggerGuards()

  constructor(private readonly engine: ReplicationEngine) {}

  executeLocally(sql: string, params?: Params, options?: QueryOptions): Promise<ExecuteResult> {
    return this.engine.database.observer.withQueryHooks(sql, params, options, () =>
      this.executeOneLocally(sql, params, options),
    )
  }

  private async executeOneLocally(sql: string, params?: Params, options?: QueryOptions): Promise<ExecuteResult> {
    const recorder = new StatementRecorder()
    const { results, newSeq, write } = await this.engine.database.observer.track(
      sql,
      () => this.executeInOneTransaction([{ sql, params }], recorder, options),
      written => writeOutcome(written.results[0]),
      error => recorder.failedTotal(error, failedStatementOutcome),
    )
    await this.waitForWriteConcernOf(newSeq, options?.writeConcern, write)
    return withoutRowCounts(results[0])
  }

  executeBatchLocally(sql: string, paramsBatch: Params[], options?: QueryOptions): Promise<ExecuteResult[]> {
    const observer = this.engine.database.observer
    return observer.withQueryHooks(sql, undefined, options, async () => {
      const recorder = new StatementRecorder()
      const { results, newSeq, write } = await observer.track(
        sql,
        () =>
          this.executeInOneTransaction(
            paramsBatch.map(params => ({ sql, params })),
            recorder,
            options,
          ),
        written => batchWriteOutcome(written.results),
        error => recorder.failedTotal(error, failedStatementOutcome),
      )
      await this.waitForWriteConcernOf(newSeq, options?.writeConcern, write)
      return results.map(withoutRowCounts)
    })
  }

  async executeForwardedLocally(
    statements: Array<{ sql: string; params?: Params }>,
    statedWriteConcern?: WriteConcern,
    executionTimeoutMs?: number,
  ): Promise<ForwardedTransactionResult> {
    const hook = this.engine.config.onBeforeForwardedQuery

    for (const { sql } of statements) {
      if (this.engine.host && replicatedSchemaChangeOf(sql))
        throw new ReplicationError('Schema changes must execute on the primary')
      if (!allowsForwardedStatement(sql)) {
        throw new ReplicationError('Forwarded statement rejected: only DML and safe DDL are allowed')
      }
    }

    if (hook) {
      for (const { sql, params } of statements) {
        hook(sql, params)
      }
    }

    const held = activeTransaction(this.engine)
    const results = held
      ? await joinTransaction(
          held,
          async tx => {
            const results = []
            for (const statement of statements) results.push(await tx.execute(statement.sql, statement.params))
            return results
          },
          { executionTimeoutMs },
        )
      : await this.executeStatementsLocally(statements, { writeConcern: statedWriteConcern, executionTimeoutMs })
    return {
      results: results.map(r => ({
        changes: r.changes,
        lastInsertRowId: typeof r.lastInsertRowId === 'bigint' ? r.lastInsertRowId.toString() : r.lastInsertRowId,
      })),
      requestId: randomUUID(),
    }
  }

  async executeStatementsLocally(
    statements: Array<{ sql: string; params?: Params }>,
    options?: QueryOptions,
  ): Promise<ExecuteResult[]> {
    const recorder = new StatementRecorder()
    let write: PrimarySchemaWrite | undefined
    let newSeq = 0n
    const results = await this.engine.database.observer.withTransactionHooks(
      statements,
      async () => {
        const written = await this.executeInOneTransaction(statements, recorder, options)
        write = written.write
        newSeq = written.newSeq
        return written.results
      },
      recorder.transactionOutcomes(),
    )
    if (write) await this.waitForWriteConcernOf(newSeq, options?.writeConcern, write)
    return results.map(withoutRowCounts)
  }

  private async waitForWriteConcernOf(
    seq: bigint,
    stated: WriteConcern | undefined,
    write: PrimarySchemaWrite,
  ): Promise<void> {
    const writeConcern = resolveWriteConcern(this.engine, stated)
    if (writeConcern) {
      await waitForWriteConcern(this.engine, seq, writeConcern, write)
    }
  }

  private async executeInOneTransaction(
    statements: Array<{ sql: string; params?: Params }>,
    meter: StatementRecorder,
    options?: QueryOptions,
  ): Promise<{ results: ExecuteResult[]; newSeq: bigint; write: PrimarySchemaWrite }> {
    const engine = this.engine
    const limit = executionTimeoutOf(options, true)
    if (engine.host && engine.history.termStartTerm !== engine.coordinatorState?.primaryTerm)
      await ensurePrimaryTermStart(engine)
    const txId = randomUUID()
    const concern = resolveWriteConcern(engine, options?.writeConcern)
    const write = new PrimarySchemaWrite(engine, this.triggerGuards, txId, !!concern && concern.level !== 'local')
    let newSeq = 0n

    const undo = write.savepoint()
    const groupable = limit === undefined && statements.length > 0 && canGroupTransaction(statements)
    const run = async (tx: SQLiteConnection) => {
      undo()
      meter.outcomes.length = 0
      if (groupable && statements.length === 1 && replicatesPages(engine.coordinatorState)) {
        const { sql, params } = statements[0]
        const written = await write.tryPageStatement(tx, sql, params).catch(error => {
          meter.outcomes.push(failedStatementOutcome(error))
          throw error
        })
        if (written) {
          meter.outcomes.push(writeOutcome(written.result))
          newSeq = written.through
          await write.end(tx)
          return [written.result]
        }
      }
      const results: ExecuteResult[] = []
      const deadline = await deadlineFor(tx, limit)

      await write.begin(tx)

      for (const { sql, params } of statements) {
        const planned = replicatedSchemaChangeOf(sql)
        const statement = (sql: string, trusted = false) =>
          deadline ? deadline.run(ms => execute(tx, sql, params, trusted, ms)) : execute(tx, sql, params, trusted)
        const apply =
          planned === null
            ? () => write.checkStatement(tx, sql, () => statement(sql))
            : () => write.run(tx, planned, statement)
        results.push(await meter.track(sql, apply, writeOutcome, failedStatementOutcome))
      }

      newSeq = await write.flushRows(tx)
      await write.end(tx)
      deadline?.remainingMs()
      return results
    }
    const results = await this.committing(write, () =>
      groupable
        ? commitReplicatedWrite(engine.writerConn, statements.length, run)
        : runWriterTransaction(engine.writerConn, run),
    )

    noteAssignedSeq(engine, newSeq)
    await this.afterSchemaChanges(write)

    return { results, newSeq, write }
  }

  private async committing<T>(write: PrimarySchemaWrite, transaction: () => Promise<T>): Promise<T> {
    let result: T
    try {
      result = await transaction()
    } catch (err) {
      write.rolledBack()
      throw err
    }
    write.committed()
    return result
  }

  private async afterSchemaChanges(write: PrimarySchemaWrite): Promise<void> {
    if (!write.sawSchemaChange || replicatesPages(this.engine.coordinatorState)) return
    const tracker = this.engine.tracker
    if (write.effects.droppedTables.length > 0 && tracker) {
      await tracker.pruneDroppedTables(this.engine.writerConn, write.effects.droppedTables)
    }
    await refreshTriggersAfterDdl(this.engine)
  }

  async executeTransactionLocally<T>(fn: (tx: Transaction) => Promise<T>, options?: QueryOptions): Promise<T> {
    const engine = this.engine
    if (engine.host && engine.history.termStartTerm !== engine.coordinatorState?.primaryTerm)
      await ensurePrimaryTermStart(engine)
    const txId = randomUUID()
    const concern = resolveWriteConcern(engine, options?.writeConcern)
    const write = new PrimarySchemaWrite(engine, this.triggerGuards, txId, !!concern && concern.level !== 'local')
    let newSeq = 0n

    const userResult = await this.committing(write, () =>
      runWriterTransaction(engine.writerConn, async tx => {
        const deadline = (await deadlineFor(tx, executionTimeoutOf(options, true))) ?? new ExecutionDeadline(undefined)

        await write.begin(tx)

        const hooks: ReplicationTransactionHooks = {
          needsCaptureCheck: () => write.needsCaptureCheck,
          checkStatement: (sql, apply) => write.checkStatement(tx, sql, apply),
          runSchemaChange: (planned, executeStatement) =>
            write.runCallbackStatement(tx, planned, (statement, trusted) =>
              trusted
                ? deadline.run(ms => execute(tx, statement, undefined, true, ms)).then(withoutRowCounts)
                : executeStatement(statement),
            ),
        }
        const replicationTx = new ReplicationTransaction(tx, hooks, deadline).withMeter(engine.database.observer.meter)
        let result: T
        try {
          result = await withTransaction(engine, tx, replicationTx, write, fn)
        } finally {
          replicationTx.end()
        }

        newSeq = await write.flushRows(tx)
        await write.end(tx)
        deadline.remainingMs()
        return result
      }),
    )

    noteAssignedSeq(engine, newSeq)
    await this.afterSchemaChanges(write)

    const writeConcern = resolveWriteConcern(engine, options?.writeConcern)
    if (writeConcern) {
      await waitForWriteConcern(engine, newSeq, writeConcern, write)
    }

    return userResult
  }
}

async function deadlineFor(conn: SQLiteConnection, limit: number | undefined): Promise<ExecutionDeadline | null> {
  if (limit === undefined) return null
  executionTimeoutOf({ executionTimeoutMs: limit }, !!(await conn.prepare('SELECT 1')).withTimeLimit)
  return new ExecutionDeadline(limit)
}
