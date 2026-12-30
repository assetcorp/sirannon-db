import { decidedTriggerSql, reconcileTriggerGuards, selectWatchedTableSet } from '../../core/cdc/trigger-guards.js'
import { dropCaptureCountTriggers, refreshMissedCaptureTriggers } from '../../core/cdc/trigger-sql.js'
import { pageWriter } from '../../core/driver/pages.js'
import type { SQLiteConnection } from '../../core/driver/types.js'
import { CHANGES_TABLE, isReservedIdentifier } from '../../core/internal-tables.js'
import type { MigrationExpiryRules } from '../../core/row-expiry/expiry-rules.js'
import { assertSqlAllowed } from '../../core/sql-guard.js'
import { maxChangeBytes } from '../../core/sync/change-bytes.js'
import {
  runSchemaChange,
  type SchemaChangeEffects,
  undoSchemaChangeEffects,
} from '../../core/sync/schema-change-run.js'
import { insertDdlChange, selectSchemaVersion, selectUserTriggers } from '../../core/system-catalog/index.js'
import {
  armMissedCapture,
  disarmMissedCapture,
  selectCaptureCounts,
} from '../../core/system-catalog/missed-capture-table.js'
import type { Params } from '../../core/types.js'
import { runInSavepoint } from '../../core/writer-transaction.js'
import { replicatesPages } from '../coordinator/page-record.js'
import { pageGroups } from '../pages/registry.js'
import { throwNotCurrentPrimary } from './coordinator-authority.js'
import type { ReplicationEngine } from './engine.js'
import {
  assertGroupReplaysSchemaChange,
  groupReplaysSchemaObjects,
  type ReplicatedSchemaChange,
} from './schema-statement.js'
import { writeTarget } from './statement-operation.js'

interface CaptureTables {
  watched: string[]
  unwatched: Set<string>
  indirect: boolean
}

async function selectDirectCounts(tx: SQLiteConnection) {
  const row = await (
    await tx.prepare('SELECT CAST(total_changes() AS TEXT) AS total, CAST(changes() AS TEXT) AS direct')
  ).get<{ total: string; direct: string }>()
  if (!row) throw new Error('SQLite returned no change count')
  return { total: BigInt(row.total), direct: BigInt(row.direct), accounted: 0n }
}

async function captureTables(tx: SQLiteConnection): Promise<CaptureTables> {
  const watched = await selectWatchedTableSet(tx, CHANGES_TABLE)
  const tables = await (
    await tx.prepare(
      "SELECT lower(name) AS name FROM pragma_table_list WHERE schema = 'main' AND type IN ('table', 'virtual')",
    )
  ).all<{ name: string }>()
  const unwatched = new Set(
    tables.map(table => table.name).filter(table => !isReservedIdentifier(table) && !watched.has(table)),
  )
  const indirect =
    unwatched.size > 0 &&
    ((await selectUserTriggers(tx)).length > 0 ||
      !!(await (
        await tx.prepare(
          "SELECT 1 FROM main.sqlite_schema AS t, pragma_foreign_key_list(t.name) AS f WHERE t.type = 'table' AND (f.on_update IN ('CASCADE','SET NULL','SET DEFAULT') OR f.on_delete IN ('CASCADE','SET NULL','SET DEFAULT')) LIMIT 1",
        )
      ).get()))
  return { watched: [...watched], unwatched, indirect }
}

/**
 * Remembers the schema version at which a primary last brought its triggers' guards in line with its watched tables,
 * so that a write transaction checks the guards again only after the schema changed.
 *
 * @internal
 */
export class PrimaryTriggerGuards {
  /** The schema version after the last committed check, or `null` before the first. */
  reconciledSchemaVersion: bigint | null = null
  tables: CaptureTables | null = null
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
  /** The expiry rules of the migration step that this transaction executes, or `null` outside a migration step. */
  migrationRules: MigrationExpiryRules | null = null
  private cursor = 0n
  private stamp: string | undefined
  missedCapture = false
  private tables: CaptureTables | null = null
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
    private readonly checkCapture = false,
  ) {
    this.term = engine.coordinatorState?.primaryTerm
    this.lease = engine.nodeSessionLeaseId
    this.store = engine.coordinatorState?.storeId
    if (replicatesPages(engine.coordinatorState)) this.checkCapture = false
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

  private checkPrimary() {
    if (this.engine.host && (this.engine.history.termStartTerm !== this.term || !this.currentPrimaryState))
      throwNotCurrentPrimary(this.engine)
  }

  async tryPageStatement(tx: SQLiteConnection, sql: string, params?: Params) {
    const schemaVersion = this.guards.reconciledSchemaVersion
    if (this.checkCapture || schemaVersion === null || !pageGroups.get(this.engine)?.active()) return
    const execute = pageWriter(tx)
    if (!execute) return
    this.checkPrimary()
    const response = await execute({
      schemaVersion,
      sql,
      params,
      nodeId: this.engine.nodeId,
      txId: this.txId,
      timestamp: this.engine.hlc.now(),
      maxChangeBytes: maxChangeBytes(this.engine.config.maxChangeBytes),
    })
    if (!response) return
    const { through, wideThrough, ...result } = response
    if (wideThrough) this.engine.log.noteWideChange(wideThrough)
    this.cursor = through
    return { result, through }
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
    this.checkPrimary()
    this.cursor = await this.engine.log.getLocalSeq()
    if (!groupReplaysSchemaObjects(this.engine) && !this.checkCapture) return
    this.schemaVersion = await selectSchemaVersion(tx)
    if (this.schemaVersion === this.guards.reconciledSchemaVersion) this.tables = this.guards.tables
    else if (groupReplaysSchemaObjects(this.engine)) await this.reconcile(tx)
    await this.startCaptureCheck(tx)
  }

  private async startCaptureCheck(tx: SQLiteConnection): Promise<void> {
    if (!this.checkCapture) return
    this.tables ??= await captureTables(tx)
    if (!this.tables.indirect) return
    await armMissedCapture(tx)
    await refreshMissedCaptureTriggers(tx, this.tables.watched)
  }

  private async finishCaptureCheck(tx: SQLiteConnection): Promise<void> {
    if (!this.checkCapture || !this.tables?.indirect) return
    await disarmMissedCapture(tx)
    await dropCaptureCountTriggers(tx)
  }

  get needsCaptureCheck(): boolean {
    return this.checkCapture && !this.missedCapture && !!this.tables?.unwatched.size
  }

  canConfirmThroughLog(table: string): boolean {
    const { host, history, lastLocalSeq } = this.engine
    return (
      !!host &&
      !!this.currentPrimaryState &&
      this.tables?.watched.includes(table) === true &&
      !this.missedCapture &&
      this.cursor === lastLocalSeq &&
      this.cursor > history.assignedBeforeTerm &&
      this.cursor > history.termStartSeq &&
      history.termStartTerm === this.term
    )
  }

  async checkStatement<T>(tx: SQLiteConnection, sql: string, execute: () => Promise<T>): Promise<T> {
    const tables = this.tables
    if (!this.checkCapture || this.missedCapture || !tables?.unwatched.size) return execute()
    const table = writeTarget(sql)
    if (table === null) return execute()
    if (!tables.indirect && !tables.unwatched.has(table)) return execute()
    const counts = tables.indirect ? selectCaptureCounts : selectDirectCounts
    const before = await counts(tx)
    const update = async (succeeded: boolean) => {
      const after = await counts(tx)
      const accounted = after.accounted - before.accounted
      const changed = after.total - before.total
      if (
        changed > 0n &&
        (succeeded || accounted > 0n || after.direct > 0n) &&
        (changed !== accounted || (after.direct > 0n && tables.unwatched.has(table)))
      )
        this.missedCapture = true
    }
    let result: T
    try {
      result = await execute()
    } catch (error) {
      await update(false).catch(() => {
        this.missedCapture = true
      })
      throw error
    }
    await update(true)
    return result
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
    await this.flushRows(tx)
    await this.finishCaptureCheck(tx)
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
      { watchCreated: !this.engine.isCoordinatorMode() || (this.engine.coordinatorState?.featureLevel ?? 0) >= 4 },
    )
    await this.log(tx, statement)
    this.sawSchemaChange = true
    this.tables = null
    this.schemaVersionStale = true
    if (groupReplaysSchemaObjects(this.engine)) await this.reconcile(tx)
    await this.startCaptureCheck(tx)
    return result
  }

  /**
   * Reads the schema version that the transaction leaves, so that {@link PrimarySchemaWrite.committed} can record it.
   *
   * @param tx - The writer connection, inside the transaction, after its last statement.
   * @returns A promise that settles once the version is read.
   */
  async end(tx: SQLiteConnection): Promise<void> {
    const pages = pageGroups.get(this.engine)
    if (pages?.active()) {
      pages.history.include(this)
      if (this.effects.droppedTables.length)
        await this.engine.tracker?.pruneDroppedTables(tx, this.effects.droppedTables)
    }
    if (this.engine.isCoordinatorMode() && !this.currentPrimaryState) throwNotCurrentPrimary(this.engine)
    await this.finishCaptureCheck(tx)
    if (!this.schemaVersionStale || !groupReplaysSchemaObjects(this.engine)) return
    this.schemaVersion = await selectSchemaVersion(tx)
    this.schemaVersionStale = false
  }

  /** Records that the guards match the schema version that the committed transaction left. */
  committed(): void {
    if (this.schemaVersion !== null && !this.schemaVersionStale) {
      this.guards.reconciledSchemaVersion = this.schemaVersion
      this.guards.tables = this.tables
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
    const { cursor, stamp } = this
    const drops = this.effects.droppedTables.slice()
    const { schemaVersion, schemaVersionStale, sawSchemaChange, missedCapture, tables } = this
    const restoreRules = this.migrationRules?.restorePoint()
    return () => {
      restoreRules?.()
      for (const revert of this.effects.undo.splice(undo).reverse()) revert()
      this.effects.droppedTables.splice(0, this.effects.droppedTables.length, ...drops)
      this.cursor = cursor
      this.stamp = stamp
      this.schemaVersion = schemaVersion
      this.schemaVersionStale = schemaVersionStale
      this.sawSchemaChange = sawSchemaChange
      this.missedCapture = missedCapture
      this.tables = tables
    }
  }

  async flushRows(tx: SQLiteConnection): Promise<bigint> {
    const through = await this.engine.log.getLocalSeq()
    if (through !== this.cursor) {
      this.stamp ??= this.engine.hlc.now()
      await this.engine.log.stampChanges(tx, this.cursor, this.txId, this.stamp)
      await this.engine.log.updateColumnVersions(tx, this.cursor, through)
      this.cursor = through
    }
    return through
  }

  private async reconcile(tx: SQLiteConnection): Promise<void> {
    const statements = await reconcileTriggerGuards(tx, CHANGES_TABLE)
    for (const statement of statements) await this.log(tx, statement)
    if (statements.length > 0) this.schemaVersionStale = true
  }

  private async log(tx: SQLiteConnection, statement: string): Promise<void> {
    this.stamp ??= this.engine.hlc.now()
    await insertDdlChange(tx, CHANGES_TABLE, {
      ddlStatement: statement,
      nodeId: this.engine.nodeId,
      txId: this.txId,
      hlc: this.stamp,
    })
  }
}
