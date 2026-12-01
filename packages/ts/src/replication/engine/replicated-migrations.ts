import { randomUUID } from 'node:crypto'
import { splitMigrationScript } from '../../core/cdc/migration-statements.js'
import type { SQLiteConnection } from '../../core/driver/types.js'
import { CHANGES_TABLE, INTERNAL_TABLE_PREFIX } from '../../core/internal-tables.js'
import { migrationContentChecksum } from '../../core/migrations/checksum.js'
import { MigrationRunner } from '../../core/migrations/runner.js'
import type { MigrationSteps } from '../../core/migrations/steps.js'
import type { Migration, MigrationResult, RollbackResult } from '../../core/migrations/types.js'
import { execute, withoutRowCounts } from '../../core/query-executor.js'
import type { ReplicatedWrites } from '../../core/replication-engines.js'
import { assertSqlAllowed } from '../../core/sql-guard.js'
import { insertMigrationChange } from '../../core/system-catalog/changes-table.js'
import { selectUserTableNames } from '../../core/system-catalog/sqlite-catalog.js'
import { ReplicationError } from '../errors.js'
import { assertReadConcern, canAcceptLocalWrite, throwNotCurrentPrimary } from './coordinator-authority.js'
import { assertReadyPhase } from './data-api.js'
import type { ReplicationEngine } from './engine.js'
import { noteAssignedSeq } from './in-sync-lag.js'
import { PrimarySchemaWrite, PrimaryTriggerGuards } from './primary-schema.js'
import { ReplicationTransaction } from './replication-transaction.js'
import { replicatedSchemaChangeOf } from './schema-statement.js'
import { activeTransaction, withTransaction } from './transaction-context.js'

function statements(sql: string): string[] {
  const result: string[] = []
  for (const { text, tokens } of splitMigrationScript(sql)) {
    const statement = text.trim().replace(/;$/, '')
    if (/^PRAGMA\s+foreign_keys\s*=\s*(?:on|off|0|1)$/i.test(statement)) continue
    assertSqlAllowed(statement)
    if (
      !replicatedSchemaChangeOf(statement) &&
      !['insert', 'replace', 'update', 'delete', 'with', 'select'].includes(tokens[0]?.lower ?? '')
    )
      throw new ReplicationError(
        'Replicated migrations accept table and schema changes and SQL that reads or writes rows',
      )
    result.push(statement)
  }
  return result
}

async function apply<T>(
  engine: ReplicationEngine,
  run: (conn: SQLiteConnection, steps: MigrationSteps) => Promise<T>,
): Promise<T> {
  if (activeTransaction(engine)) throw new ReplicationError('Migrations require a separate transaction on the primary')
  if (!engine.running || !(await canAcceptLocalWrite(engine))) throwNotCurrentPrimary(engine)
  if (engine.isCoordinatorMode() && (engine.coordinatorState?.featureLevel ?? 0) < 4)
    throw new ReplicationError('Replication of migration history requires group feature level 4')
  const term = engine.coordinatorState?.primaryTerm
  const writer = engine.writerConn
  let seq = 0n
  const steps: MigrationSteps = {
    validate: sql => {
      statements(sql)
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
          steps.execute = async (_conn, step) => {
            if (!begun) {
              begun = true
              for (const table of await selectUserTableNames(tx, INTERNAL_TABLE_PREFIX)) {
                if (engine.tracker && !engine.tracker.watchedTables.has(table))
                  schema.effects.undo.push(await engine.tracker.watchCreatedTable(tx, table))
              }
              await schema.begin(tx)
            }
            const handle = new ReplicationTransaction(tx, {
              runSchemaChange: (planned, exec) =>
                schema.run(tx, planned, (statement, trusted) =>
                  trusted ? execute(tx, statement, undefined, true).then(withoutRowCounts) : exec(statement),
                ),
            })
            try {
              if (typeof step === 'function')
                await withTransaction(engine, tx, handle, schema, async handle => step(handle))
              else for (const statement of statements(step)) await handle.execute(statement)
            } finally {
              handle.end()
            }
          }
          steps.recorded = (_conn, migration, direction) =>
            insertMigrationChange(
              tx,
              CHANGES_TABLE,
              {
                direction,
                version: migration.version,
                name: migration.name,
                checksum: migrationContentChecksum(migration),
              },
              { nodeId: engine.nodeId, txId, hlc: engine.hlc.now() },
            )
          const outcome = await fn(tx)
          if (begun) {
            await engine.log.stampChanges(tx, before, txId)
            seq = await engine.log.getLocalSeq()
            await engine.log.updateColumnVersions(tx, before, seq)
            await schema.end(tx)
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
        if (schema.effects.droppedTables.length)
          await engine.tracker?.pruneDroppedTables(writer, schema.effects.droppedTables)
        return result
      } catch (error) {
        schema.rolledBack()
        throw error
      }
    },
  }
  return run(conn, steps)
}

/** Routes database writes and migration history through the running group.
 * @param engine - The database's replication engine.
 * @returns The operations that the registry installs for the group's lifetime.
 * @internal
 */
export function databaseWrites(engine: ReplicationEngine): ReplicatedWrites {
  const exclusive = <T>(fn: () => Promise<T>) => {
    if (activeTransaction(engine))
      return Promise.reject(new ReplicationError('Migrations require a separate transaction on the primary'))
    return engine.host ? engine.database.withReplicationWriter(fn) : fn()
  }
  return {
    execute: engine.execute.bind(engine),
    executeBatch: engine.executeBatch.bind(engine),
    executeTransaction: engine.executeTransaction.bind(engine),
    transaction: engine.transaction.bind(engine),
    stop: () => engine.stop(),
    authorizeRead: engine.host
      ? async level => {
          const held = activeTransaction(engine)
          if (held) return held.conn
          assertReadyPhase(engine, 'serve reads')
          await assertReadConcern(engine, level)
          return undefined
        }
      : undefined,
    migrate: (set: Migration[]): Promise<MigrationResult> =>
      exclusive(() => apply(engine, (conn, steps) => MigrationRunner.run(conn, set, steps))),
    rollback: (set: Migration[], version?: number): Promise<RollbackResult> =>
      exclusive(() => apply(engine, (conn, steps) => MigrationRunner.rollback(conn, set, version, steps))),
  }
}

const migrations = new WeakMap<ReplicationEngine, { term: bigint; done: Promise<void> }>()
/** Applies the registry migrations that were deferred until this group acquired primary authority.
 * @param engine - The group that may have taken primary duty.
 * @returns When the migrations for this term have finished.
 * @internal
 */
export async function applyRegistryMigrations(engine: ReplicationEngine): Promise<void> {
  const run = engine.database.registryMigrations
  const state = engine.coordinatorState
  if (
    !run ||
    !engine.running ||
    !engine.history.active ||
    !state ||
    !engine.coordinatorAuthority ||
    engine.inSync.restartProof ||
    engine.syncState.phase !== 'ready'
  )
    return
  const previous = migrations.get(engine)
  if (previous?.term === state.primaryTerm) return previous.done
  const done = Promise.resolve()
    .then(run)
    .catch(error => {
      if (migrations.get(engine)?.done === done) migrations.delete(engine)
      throw error
    })
  migrations.set(engine, { term: state.primaryTerm, done })
  return done
}
