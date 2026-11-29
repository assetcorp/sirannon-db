import type { ChangeTracker } from '../../core/cdc/change-tracker.js'
import type { SQLiteConnection } from '../../core/driver/types.js'
import { INTERNAL_TABLE_PREFIX } from '../../core/internal-tables.js'
import { dumpSchema, tablesInFkOrder } from '../../core/sync/schema-dump.js'
import { IDENTIFIER_RE } from '../../core/sync/validators.js'
import {
  deleteSyncTableStates,
  deleteTriggerSilence,
  ensureChangesTable,
  ensureMetaTable,
  ensureReplicationStateTables,
  ensureTriggerSilenceTable,
  insertTriggerSilence,
  selectUserViewsAndTriggers,
  setForeignKeysEnabled,
} from '../../core/system-catalog/index.js'
import { ReplicationError } from '../errors.js'

export class SchemaOps {
  constructor(
    private readonly conn: SQLiteConnection,
    private readonly changesTable: string,
  ) {}

  async ensureReplicationTables(): Promise<void> {
    await ensureChangesTable(this.conn, this.changesTable)
    await ensureReplicationStateTables(this.conn)
    await ensureMetaTable(this.conn)
  }

  async dumpSchema(conn: SQLiteConnection, excludePrefix: string = INTERNAL_TABLE_PREFIX): Promise<string[]> {
    return dumpSchema(conn, excludePrefix)
  }

  async dumpViewsAndTriggers(conn: SQLiteConnection): Promise<string[]> {
    return (await selectUserViewsAndTriggers(conn)).map(routine => routine.sql)
  }

  async getTablesInFkOrder(conn: SQLiteConnection): Promise<string[]> {
    return tablesInFkOrder(conn)
  }

  async wipeTables(conn: SQLiteConnection, tables: string[], tracker: ChangeTracker): Promise<void> {
    for (const table of tables) {
      if (!IDENTIFIER_RE.test(table)) {
        throw new ReplicationError(`Invalid table name: ${table}`)
      }
    }

    await setForeignKeysEnabled(conn, false)
    try {
      await conn.transaction(async tx => {
        for (const table of tables) {
          await tracker.stopCapturing(tx, table)
        }
        await ensureTriggerSilenceTable(tx)
        const silenced = await insertTriggerSilence(tx)
        const reversed = [...tables].reverse()
        for (const table of reversed) {
          await tx.exec(`DELETE FROM "${table}"`)
        }
        if (silenced) await deleteTriggerSilence(tx)
        await deleteSyncTableStates(tx)
      })
    } finally {
      await setForeignKeysEnabled(conn, true)
    }
  }
}
