import { decidedTriggerSql, reconcileTriggerGuards, selectWatchedTableSet } from '../../core/cdc/trigger-guards.js'
import type { SQLiteConnection } from '../../core/driver/types.js'
import { CHANGES_TABLE } from '../../core/internal-tables.js'
import { assertSqlAllowed } from '../../core/sql-guard.js'
import {
  runSchemaChange,
  type SchemaChangeEffects,
  undoSchemaChangeEffects,
} from '../../core/sync/schema-change-run.js'
import { insertDdlChange, selectSchemaVersion } from '../../core/system-catalog/index.js'
import { runInSavepoint } from '../../core/writer-transaction.js'
import { throwNotCurrentPrimary } from './coordinator-authority.js'
import type { ReplicationEngine } from './engine.js'
import {
  assertGroupReplaysSchemaChange,
  groupReplaysSchemaObjects,
  type ReplicatedSchemaChange,
} from './schema-statement.js'

/**
 * Remembers the schema version at which a primary last brought its triggers' guards in line with its watched tables,
 * so that a write transaction checks the guards again only after the schema changed.
 *
 * @internal
 */
export class PrimaryTriggerGuards {
  /** The schema version after the last committed check, or `null` before the first. */
  reconciledSchemaVersion: bigint | null = null
}

/**
 * Records the schema changes of one write transaction on a primary: it logs each statement for replicas inside the
 * transaction, guards each trigger by which tables are watched, and logs every guard that a watch or an unwatch
 * outside the transaction changed, ahead of the transaction's rows.
 *
 * @internal
 */
export class PrimarySchemaWrite {
  /** The undo calls and dropped tables of the transaction's schema changes. */
  readonly effects: SchemaChangeEffects = { undo: [], droppedTables: [] }
  /** Whether the transaction ran a schema change. */
  sawSchemaChange = false
  private schemaVersion: bigint | null = null
  private schemaVersionStale = false
  private readonly term: bigint | undefined
  private readonly lease: string | null
  private readonly store: string | undefined

  /**
   * @param engine - The primary's engine.
   * @param guards - The engine's record of its last guard check.
   * @param txId - The transaction's ID, which every logged statement carries.
   */
  constructor(
    private readonly engine: ReplicationEngine,
    private readonly guards: PrimaryTriggerGuards,
    private readonly txId: string,
  ) {
    this.term = engine.coordinatorState?.primaryTerm
    this.lease = engine.nodeSessionLeaseId
    this.store = engine.coordinatorState?.storeId
  }

  get currentPrimaryState() {
    const engine = this.engine
    const state = engine.coordinatorState
    const session = engine.host ? engine.host.liveLease : engine.nodeSessionLeaseId
    return engine.running &&
      engine.coordinatorAuthority &&
      state &&
      state.primaryTerm === this.term &&
      state.currentPrimary?.nodeId === engine.nodeId &&
      state.storeId === this.store &&
      this.lease &&
      session === this.lease
      ? state
      : null
  }

  /**
   * Brings every trigger's guard in line with the watched tables when the schema changed since the last check, and
   * logs each statement that it ran.
   *
   * @param tx - The writer connection, inside the transaction, before the transaction's first statement.
   * @returns A promise that settles once the guards are in line.
   * @throws ReplicationError when a trigger writes to watched and unwatched tables, because the file changed outside
   * this engine.
   */
  async begin(tx: SQLiteConnection): Promise<void> {
    if (!groupReplaysSchemaObjects(this.engine)) return
    this.schemaVersion = await selectSchemaVersion(tx)
    if (this.schemaVersion !== this.guards.reconciledSchemaVersion) await this.reconcile(tx)
  }

  /**
   * Returns what `execute` returns for one schema change, once the change, its effects on change capture, and its log
   * entry are all written inside the transaction.
   *
   * @param tx - The writer connection, inside the transaction.
   * @param planned - The schema change.
   * @param execute - Executes a statement on `tx`, skipping the reserved identifier check when `trusted` is `true`, which
   * it is only for a trigger that carries the guard that this node added after the caller's statement passed that check.
   * @returns What `execute` returns.
   * @throws ReplicationError when a group member cannot replay the change, or when a new trigger writes to watched and
   * unwatched tables.
   */
  async run<T>(
    tx: SQLiteConnection,
    planned: ReplicatedSchemaChange,
    execute: (statement: string, trusted: boolean) => Promise<T>,
  ): Promise<T> {
    assertGroupReplaysSchemaChange(this.engine, planned.change)
    const { change } = planned
    const statement =
      change.kind === 'create-trigger'
        ? decidedTriggerSql(
            planned.statement,
            change.name,
            change.writes,
            await selectWatchedTableSet(tx, CHANGES_TABLE),
          )
        : planned.statement
    const guarded = statement !== planned.statement
    if (guarded) assertSqlAllowed(planned.statement)
    const result = await runSchemaChange(
      tx,
      { statement, change },
      this.engine.tracker ?? null,
      this.effects,
      sql => execute(sql, guarded),
      !this.engine.isCoordinatorMode() || (this.engine.coordinatorState?.featureLevel ?? 0) >= 4,
    )
    await this.log(tx, statement)
    this.sawSchemaChange = true
    this.schemaVersionStale = true
    if (groupReplaysSchemaObjects(this.engine)) await this.reconcile(tx)
    return result
  }

  /**
   * Reads the schema version that the transaction leaves, so that {@link PrimarySchemaWrite.committed} can record it.
   *
   * @param tx - The writer connection, inside the transaction, after its last statement.
   * @returns A promise that settles once the version is read.
   */
  async end(tx: SQLiteConnection): Promise<void> {
    if (this.engine.isCoordinatorMode() && !this.currentPrimaryState) throwNotCurrentPrimary(this.engine)
    if (!this.schemaVersionStale || !groupReplaysSchemaObjects(this.engine)) return
    this.schemaVersion = await selectSchemaVersion(tx)
    this.schemaVersionStale = false
  }

  /** Records that the guards match the schema version that the committed transaction left. */
  committed(): void {
    if (this.schemaVersion !== null && !this.schemaVersionStale) {
      this.guards.reconciledSchemaVersion = this.schemaVersion
    }
  }

  /** Restores the change tracker's records that the rolled-back transaction's schema changes moved. */
  rolledBack(): void {
    undoSchemaChangeEffects(this.effects)
  }

  async runCallbackStatement<T>(
    tx: SQLiteConnection,
    planned: ReplicatedSchemaChange,
    execute: (statement: string, trusted: boolean) => Promise<T>,
  ): Promise<T> {
    const undo = this.savepoint()
    try {
      return await runInSavepoint(tx, () => this.run(tx, planned, execute))
    } catch (error) {
      undo()
      throw error
    }
  }

  savepoint(): () => void {
    const undo = this.effects.undo.length
    const drops = this.effects.droppedTables.slice()
    const { schemaVersion, schemaVersionStale, sawSchemaChange } = this
    return () => {
      for (const revert of this.effects.undo.splice(undo).reverse()) revert()
      this.effects.droppedTables.splice(0, this.effects.droppedTables.length, ...drops)
      this.schemaVersion = schemaVersion
      this.schemaVersionStale = schemaVersionStale
      this.sawSchemaChange = sawSchemaChange
    }
  }

  private async reconcile(tx: SQLiteConnection): Promise<void> {
    const statements = await reconcileTriggerGuards(tx, CHANGES_TABLE)
    for (const statement of statements) await this.log(tx, statement)
    if (statements.length > 0) this.schemaVersionStale = true
  }

  private async log(tx: SQLiteConnection, statement: string): Promise<void> {
    await insertDdlChange(tx, CHANGES_TABLE, {
      ddlStatement: statement,
      nodeId: this.engine.nodeId,
      txId: this.txId,
      hlc: this.engine.hlc.now(),
    })
  }
}
