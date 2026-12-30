import { randomUUID } from 'node:crypto'
import { splitMigrationScript } from '../../core/cdc/migration-statements.js'
import type { SQLiteConnection } from '../../core/driver/types.js'
import { CHANGES_TABLE, INTERNAL_TABLE_PREFIX } from '../../core/internal-tables.js'
import { MigrationRunner } from '../../core/migrations/runner.js'
import type { MigrationSteps } from '../../core/migrations/steps.js'
import type { Migration, MigrationResult, RollbackResult } from '../../core/migrations/types.js'
import { execute, withoutRowCounts } from '../../core/query-executor.js'
import type { QueryOptions } from '../../core/query-types.js'
import type { PageMaintenance, ReplicatedWrites } from '../../core/replication-engines.js'
import { type ExpiryPragma, readExpiryPragma } from '../../core/row-expiry/expiry-pragma.js'
import { type ExpiryRuleChange, MigrationExpiryRules } from '../../core/row-expiry/expiry-rules.js'
import { assertSqlAllowed } from '../../core/sql-guard.js'
import { insertExpiryChange, insertMigrationChange } from '../../core/system-catalog/changes-table.js'
import { selectUserTableNames } from '../../core/system-catalog/sqlite-catalog.js'
import { ROW_EXPIRY_FEATURE_LEVEL } from '../coordinator/group-rules.js'
import { replicatesPages } from '../coordinator/page-record.js'
import { ReplicationError } from '../errors.js'

const SWEEP_OPTIONS: QueryOptions = { writeConcern: { level: 'majority' } }

import { withReplicationLease } from '../node/pooled-writer.js'
import { pageGroups } from '../pages/registry.js'
import { replicatedChangeLog } from './change-log-retention.js'
import { assertReadConcern, canAcceptLocalWrite, throwNotCurrentPrimary } from './coordinator-authority.js'
import { assertReadyPhase } from './data-api.js'
import type { ReplicationEngine } from './engine.js'
import { noteAssignedSeq } from './in-sync-lag.js'
import { PrimarySchemaWrite, PrimaryTriggerGuards } from './primary-schema.js'
import { ReplicationTransaction } from './replication-transaction.js'
import { replicatedSchemaChangeOf } from './schema-statement.js'
import { ensurePrimaryTermStart } from './term-history.js'
import { activeTransaction, joinStatement, withTransaction } from './transaction-context.js'

interface MigrationStatement {
  text: string
  pragma: ExpiryPragma | null
}

function statements(sql: string): MigrationStatement[] {
  const result: MigrationStatement[] = []
  for (const { text, tokens } of splitMigrationScript(sql)) {
    const statement = text.trim().replace(/;$/, '')
    if (/^PRAGMA\s+foreign_keys\s*=\s*(?:on|off|0|1)$/i.test(statement)) continue
    const pragma = readExpiryPragma(tokens)
    if (typeof pragma === 'string') throw new ReplicationError(`The migration holds an invalid pragma: ${pragma}`)
    if (pragma !== null) {
      result.push({ text: statement, pragma })
      continue
    }
    assertSqlAllowed(statement)
    if (
      !replicatedSchemaChangeOf(statement) &&
      !['insert', 'replace', 'update', 'delete', 'with', 'select'].includes(tokens[0]?.lower ?? '')
    )
      throw new ReplicationError(
        'Replicated migrations accept table and schema changes, SQL that reads or writes rows, and Sirannon pragmas',
      )
    result.push({ text: statement, pragma: null })
  }
  return result
}

function validatedStatements(engine: ReplicationEngine, sql: string): MigrationStatement[] {
  const checked = statements(sql)
  if (
    checked.some(statement => statement.pragma !== null) &&
    engine.isCoordinatorMode() &&
    (engine.coordinatorState?.featureLevel ?? 0) < ROW_EXPIRY_FEATURE_LEVEL
  )
    throw new ReplicationError(
      `Replication of expiry rules requires group feature level ${ROW_EXPIRY_FEATURE_LEVEL}; raise the group's feature level once every member supports it`,
    )
  return checked
}

async function apply<T>(
  engine: ReplicationEngine,
  run: (conn: SQLiteConnection, steps: MigrationSteps) => Promise<T>,
): Promise<{ value: T; last?: PrimarySchemaWrite }> {
  if (activeTransaction(engine)) throw new ReplicationError('Migrations require a separate transaction on the primary')
  if (!engine.running || !(await canAcceptLocalWrite(engine))) throwNotCurrentPrimary(engine)
  if (engine.isCoordinatorMode() && (engine.coordinatorState?.featureLevel ?? 0) < 4)
    throw new ReplicationError('Replication of migration history requires group feature level 4')
  const term = engine.coordinatorState?.primaryTerm
  const writer = engine.writerConn
  let last: PrimarySchemaWrite | undefined
  let seq = 0n
  const rowExpiry = engine.database.rowExpiryEnabled
  const steps: MigrationSteps = {
    rowExpiry,
    validate: sql => {
      validatedStatements(engine, sql)
    },
  }
  const conn: SQLiteConnection = {
    exec: sql => writer.exec(sql),
    prepare: sql => writer.prepare(sql),
    close: async () => {},
    transaction: async fn => {
      const txId = randomUUID()
      const schema = new PrimarySchemaWrite(engine, new PrimaryTriggerGuards(), txId)
      try {
        const result = await writer.transaction(async tx => {
          const before = await engine.log.getLocalSeq()
          let begun = false
          let historyWritten = false
          steps.execute = async (_conn, step) => {
            if (!begun) {
              begun = true
              for (const table of await selectUserTableNames(tx, INTERNAL_TABLE_PREFIX)) {
                if (engine.tracker && !engine.tracker.watchedTables.has(table))
                  schema.effects.undo.push(await engine.tracker.watchCreatedTable(tx, table))
              }
              await schema.begin(tx)
            }
            const rules = await MigrationExpiryRules.read(tx)
            schema.migrationRules = rules
            const recordRule = (change: ExpiryRuleChange) =>
              insertExpiryChange(tx, CHANGES_TABLE, change, { nodeId: engine.nodeId, txId, hlc: engine.hlc.now() })
            const handle = new ReplicationTransaction(tx, {
              runSchemaChange: (planned, exec) =>
                rules.follow(planned.statement, () =>
                  schema.runCallbackStatement(tx, planned, (statement, trusted) =>
                    trusted ? execute(tx, statement, undefined, true).then(withoutRowCounts) : exec(statement),
                  ),
                ),
            })
            try {
              if (typeof step === 'function')
                await withTransaction(engine, tx, handle, schema, async handle => step(handle))
              else
                for (const statement of validatedStatements(engine, step)) {
                  if (statement.pragma === null) await handle.execute(statement.text)
                  else if (rowExpiry) await rules.apply(statement.pragma, recordRule)
                }
              await rules.settle(recordRule)
            } finally {
              handle.end()
              schema.migrationRules = null
            }
          }
          const record: NonNullable<MigrationSteps['recorded']> = async (_conn, row, direction) => {
            await insertMigrationChange(
              tx,
              CHANGES_TABLE,
              { ...row, direction },
              { nodeId: engine.nodeId, txId, hlc: engine.hlc.now() },
            )
            historyWritten = true
          }
          steps.recorded = record
          steps.checksumFilled = (conn, row) => record(conn, row, 'up')
          const outcome = await fn(tx)
          if (begun || historyWritten) {
            if (begun) await schema.flushRows(tx)
            await engine.log.stampChanges(tx, before, txId)
            seq = await engine.log.getLocalSeq()
            await schema.end(tx)
            if (replicatesPages(engine.coordinatorState)) last = schema
            if (
              !engine.running ||
              !(await canAcceptLocalWrite(engine)) ||
              term !== engine.coordinatorState?.primaryTerm
            )
              throwNotCurrentPrimary(engine)
          }
          return outcome
        })
        schema.committed()
        if (seq) noteAssignedSeq(engine, seq)
        if (schema.effects.droppedTables.length && !replicatesPages(engine.coordinatorState))
          await engine.tracker?.pruneDroppedTables(writer, schema.effects.droppedTables)
        return result
      } catch (error) {
        schema.rolledBack()
        throw error
      }
    },
  }
  const value = await run(conn, steps)
  return { value, last }
}

function copiesPages(engine: ReplicationEngine): boolean {
  const state = engine.coordinatorState
  return replicatesPages(state) || !!state?.pageUpgrade
}

async function maintenanceGroup(engine: ReplicationEngine) {
  if (activeTransaction(engine))
    throw new ReplicationError('Change-log maintenance requires a separate transaction on the primary')
  const pages = pageGroups.get(engine)
  if (!pages?.active() || !(await canAcceptLocalWrite(engine))) throwNotCurrentPrimary(engine)
  assertReadyPhase(engine, 'accept operations')
  return pages
}

export function databaseWrites(engine: ReplicationEngine): ReplicatedWrites {
  const exclusive = async <T>(fn: () => Promise<{ value: T; last?: PrimarySchemaWrite }>) => {
    if (activeTransaction(engine))
      throw new ReplicationError('Migrations require a separate transaction on the primary')
    if (engine.host && engine.history.termStartTerm !== engine.coordinatorState?.primaryTerm)
      await ensurePrimaryTermStart(engine)
    const { value, last } = await withReplicationLease(engine.writerConn, fn)
    if (last) {
      const pages = pageGroups.get(engine)
      if (!pages?.active()) throwNotCurrentPrimary(engine)
      await pages.history.wait(last, false)
    }
    return value
  }
  return {
    execute: engine.execute.bind(engine),
    executeBatch: engine.executeBatch.bind(engine),
    executeTransaction: engine.executeTransaction.bind(engine),
    transaction: engine.transaction.bind(engine),
    stop: () => engine.stop(),
    inTransaction: () => !!activeTransaction(engine),
    get compaction() {
      const group = pageGroups.get(engine)
      if (
        !group?.active() ||
        activeTransaction(engine) ||
        engine.coordinatorState?.currentPrimary?.nodeId !== engine.nodeId
      )
        return undefined
      assertReadyPhase(engine, 'accept operations')
      return group.compaction.begin()
    },
    get maintenance(): PageMaintenance | undefined {
      if (!copiesPages(engine)) return undefined
      return async work => {
        const pages = await maintenanceGroup(engine)
        const write = new PrimarySchemaWrite(engine, new PrimaryTriggerGuards(), randomUUID())
        const result = await engine.writerConn.transaction(async () => {
          pages.history.include(write)
          return work(engine.writerConn, engine)
        })
        await pages.history.wait(write, false)
        return result
      }
    },
    authorizeMaintenance: async () => {
      if (copiesPages(engine)) await maintenanceGroup(engine)
    },
    changeLog: replicatedChangeLog(engine),
    sweep: async (sql, params) => {
      if (!engine.running || activeTransaction(engine)) return null
      try {
        assertReadyPhase(engine, 'accept operations')
      } catch {
        return null
      }
      if (!(await canAcceptLocalWrite(engine))) return null
      return engine.localExecutor.executeLocally(sql, params, engine.isCoordinatorMode() ? SWEEP_OPTIONS : undefined)
    },
    authorizeRead: async level => {
      const held = activeTransaction(engine)
      if (held)
        return {
          conn: held.conn,
          deadline: held.tx.executionDeadline,
          join: (sql, run) => joinStatement(held, sql, run),
        }
      if (engine.usesDatabaseWriter) {
        assertReadyPhase(engine, 'serve reads')
        await assertReadConcern(engine, level)
      }
      return undefined
    },
    migrate: (set: Migration[]): Promise<MigrationResult> =>
      exclusive(() => apply(engine, (conn, steps) => MigrationRunner.run(conn, set, steps))),
    rollback: (set: Migration[], version?: number): Promise<RollbackResult> =>
      exclusive(() => apply(engine, (conn, steps) => MigrationRunner.rollback(conn, set, version, steps))),
  }
}

const migrations = new WeakMap<ReplicationEngine, { term: bigint; done: Promise<void> }>()
export async function applyRegistryMigrations(engine: ReplicationEngine): Promise<void> {
  const run = engine.database.registryMigrations
  const state = engine.coordinatorState
  if (
    !run ||
    !engine.running ||
    engine.database.closed ||
    !engine.history.active ||
    !state ||
    !engine.coordinatorAuthority ||
    engine.inSync.restartProof ||
    engine.syncState.phase !== 'ready'
  )
    return
  const previous = migrations.get(engine)
  if (previous?.term === state.primaryTerm) return previous.done
  engine.backgroundWrites++
  const done = Promise.resolve()
    .then(run)
    .catch(error => {
      if (migrations.get(engine)?.done === done) migrations.delete(engine)
      throw error
    })
    .finally(() => {
      engine.backgroundWrites--
    })
  migrations.set(engine, { term: state.primaryTerm, done })
  return done
}
