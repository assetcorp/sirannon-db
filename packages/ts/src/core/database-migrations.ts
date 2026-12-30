import type { ChangeTracker } from './cdc/change-tracker.js'
import type { LocalSchemaChanges } from './cdc/local-schema-changes.js'
import {
  captureKeepingConnection,
  migrationCaptureTracker,
  migrationSchemaConnection,
  restoreMigrationCapture,
} from './cdc/migration-capture.js'
import { settleMigrationRenames } from './cdc/migration-renames.js'
import type { ConnectionPool } from './connection-pool.js'
import type { SQLiteConnection } from './driver/types.js'
import type { ExecutionDeadline } from './execution-deadline.js'
import { MIGRATIONS_TABLE } from './internal-tables.js'
import { MigrationRunner } from './migrations/runner.js'
import type { Migration, MigrationResult, RollbackResult } from './migrations/types.js'
import { SyncStamper } from './sync/stamper.js'
import { type AppliedMigrationRow, selectAppliedMigrations, selectTableExists } from './system-catalog/index.js'
import type { WriteGate } from './worker/gate.js'
import type { WriteStamps } from './write-stamps.js'
import type { WriterLock } from './writer-lock.js'

/**
 * Gives a migration the change capture of the database that it changes.
 *
 * @internal
 */
export interface MigratedDatabase {
  changeTracker: () => ChangeTracker | null
  schemaChanges: LocalSchemaChanges
  stamps: WriteStamps
}

async function refreshTriggersAfterSchemaChange(
  tracker: ChangeTracker | null,
  capture: ChangeTracker | null,
  conn: SQLiteConnection,
  schemaChanges: LocalSchemaChanges,
): Promise<void> {
  if (capture) {
    await restoreMigrationCapture(capture, conn)
    const restore = await settleMigrationRenames(capture, migrationSchemaConnection(conn), tracker)
    if (restore !== null) schemaChanges.onRollback(restore)
  }
  if (!tracker || tracker.watchedTables.size === 0) return
  await tracker.refreshAllTriggersUsingConnection(migrationSchemaConnection(conn))
}

/**
 * Applies the pending migrations on the writer and returns what the runner applied, keeping change capture on every
 * table whose writes reach the change log.
 *
 * Capture covers each table that the database watches and each table that carries change-capture triggers from
 * another process or an earlier session. A migration that drops a column of such a table, or copies it into a new
 * table, leaves its triggers in place for every write after that statement, while the rows that the migration copies
 * into a table that it creates stay out of the change log.
 *
 * When the database stamps its changes, every migration transaction first stamps the changes that another process
 * wrote, then leaves the changes that the migration writes unstamped and raises the stamp floor above them, because each device applies the
 * registry's migrations itself.
 *
 * @param conn - The writer connection.
 * @param database - The change capture of the database.
 * @param migrations - The registry's migrations.
 * @param deadline - The deadline of the hold that runs the migrations' functions, which a write that a function makes
 * through the database can end, or `null` when no migration is a function.
 * @param rowExpiry - Whether the registry has row expiry, which stores the rules that Sirannon pragmas declare.
 * @returns The migrations that the runner applied.
 * @internal
 */
export async function migrateWithTriggerRefresh(
  conn: SQLiteConnection,
  database: MigratedDatabase,
  migrations: Migration[],
  deadline: ExecutionDeadline | null = null,
  rowExpiry = false,
): Promise<MigrationResult> {
  const migration = migrationConnection(conn, database)
  return MigrationRunner.run(migration.conn, migrations, { recorded: migration.refresh, rowExpiry }, deadline)
}

function migrationConnection(
  conn: SQLiteConnection,
  { changeTracker, schemaChanges, stamps }: MigratedDatabase,
): { conn: SQLiteConnection; refresh: (txConn: SQLiteConnection) => Promise<void> } {
  const refreshers = new WeakMap<SQLiteConnection, () => Promise<void>>()
  const migrateIn = async <T>(txConn: SQLiteConnection, fn: (aware: SQLiteConnection) => Promise<T>): Promise<T> => {
    const tracker = changeTracker()
    const capture = await migrationCaptureTracker(txConn, tracker)
    const stamping =
      stamps.stamper ?? (capture === null ? null : await SyncStamper.init(txConn, capture.changeLogTable))
    const aware = capture === null ? txConn : captureKeepingConnection(capture, txConn)
    refreshers.set(aware, () => refreshTriggersAfterSchemaChange(tracker, capture, txConn, schemaChanges))
    try {
      await stamping?.openStamps(txConn)
      const value = await fn(aware)
      await stamping?.claimWithoutStamping(txConn)
      return value
    } finally {
      refreshers.delete(aware)
    }
  }
  return {
    conn: {
      ...conn,
      transaction: fn => schemaChanges.within(false, () => conn.transaction(txConn => migrateIn(txConn, fn))),
    },
    refresh: async txConn => {
      await refreshers.get(txConn)?.()
    },
  }
}

/**
 * Rolls back applied migrations on the writer and returns what the runner rolled back, refreshing the change-capture
 * triggers afterwards, and treats the changes that the rollback writes as {@link migrateWithTriggerRefresh} treats a
 * migration's.
 *
 * @param conn - The writer connection.
 * @param database - The change capture of the database.
 * @param migrations - The registry's migrations.
 * @param version - The version to roll back to, or `undefined` for the newest migration alone.
 * @param deadline - The deadline of the hold that runs the migrations' functions, which a write that a function makes
 * through the database can end, or `null` when no migration is a function.
 * @param rowExpiry - Whether the registry has row expiry, which stores the rules that Sirannon pragmas declare.
 * @returns The migrations that the runner rolled back.
 * @internal
 */
export async function rollbackWithTriggerRefresh(
  conn: SQLiteConnection,
  database: MigratedDatabase,
  migrations: Migration[],
  version?: number,
  deadline: ExecutionDeadline | null = null,
  rowExpiry = false,
): Promise<RollbackResult> {
  const migration = migrationConnection(conn, database)
  return MigrationRunner.rollback(
    migration.conn,
    migrations,
    version,
    { recorded: migration.refresh, rowExpiry },
    deadline,
  )
}

export async function readAppliedMigrations(conn: SQLiteConnection): Promise<AppliedMigrationRow[]> {
  if (!(await selectTableExists(conn, MIGRATIONS_TABLE))) return []
  return selectAppliedMigrations(conn)
}

export interface DatabaseMigrationDeps extends MigratedDatabase {
  pool: ConnectionPool
  writeGate: WriteGate
  writerLock: WriterLock
  rowExpiry: boolean
}

export class DatabaseMigrationController {
  constructor(private readonly deps: DatabaseMigrationDeps) {}

  migrate(migrations: Migration[]): Promise<MigrationResult> {
    const { pool, rowExpiry } = this.deps
    return this.holdWriter(migrations, 'up', deadline =>
      migrateWithTriggerRefresh(pool.acquireWriter(), this.deps, migrations, deadline, rowExpiry),
    )
  }

  rollback(migrations: Migration[], version?: number): Promise<RollbackResult> {
    const { pool, rowExpiry } = this.deps
    return this.holdWriter(migrations, 'down', deadline =>
      rollbackWithTriggerRefresh(pool.acquireWriter(), this.deps, migrations, version, deadline, rowExpiry),
    )
  }

  private holdWriter<T>(
    migrations: Migration[],
    step: 'up' | 'down',
    operation: (deadline: ExecutionDeadline | null) => Promise<T>,
  ): Promise<T> {
    const { writerLock, writeGate, stamps } = this.deps
    const callsApplication =
      Array.isArray(migrations) && migrations.some(migration => typeof migration?.[step] === 'function')
    const withUpgradedTriggers = async (deadline: ExecutionDeadline | null): Promise<T> => {
      await stamps.upgradeTriggers()
      return operation(deadline)
    }
    return writeGate.confirm(() =>
      callsApplication
        ? writerLock.runCallback(withUpgradedTriggers)
        : writerLock.run(() => withUpgradedTriggers(null)),
    )
  }

  applied(): Promise<AppliedMigrationRow[]> {
    const { writerLock, pool } = this.deps
    if (pool.isReadOnly) return pool.withReader(readAppliedMigrations)
    return writerLock.run(() => readAppliedMigrations(pool.acquireWriter()))
  }
}
