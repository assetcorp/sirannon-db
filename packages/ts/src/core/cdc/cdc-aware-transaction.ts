import type { SQLiteConnection } from '../driver/types.js'
import { Transaction } from '../transaction.js'
import type { LocalSchemaChanges } from './local-schema-changes.js'

export class CdcAwareTransaction extends Transaction {
  constructor(
    private readonly txConn: SQLiteConnection,
    private readonly schemaChanges: LocalSchemaChanges,
  ) {
    super(txConn)
  }

  protected aroundStatement<T>(sql: string, apply: () => Promise<T>): Promise<T> {
    return this.schemaChanges.run(this.txConn, sql, apply)
  }

  protected aroundBatch<T>(sql: string, apply: () => Promise<T>): Promise<T> {
    return this.schemaChanges.run(this.txConn, sql, apply)
  }
}
