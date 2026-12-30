import type { SQLiteConnection } from '../driver/types.js'
import { declaredKey, type RowKey } from './row-identity.js'

export class PkResolver {
  constructor(private readonly conn: SQLiteConnection) {}

  keyOf(table: string, cache?: Map<string, RowKey>): Promise<RowKey> {
    return declaredKey(this.conn, table, cache)
  }

  async forTableOnConnection(conn: SQLiteConnection, table: string): Promise<string[]> {
    return identifyingColumns(await declaredKey(conn, table))
  }
}

export function identifyingColumns(key: RowKey): string[] {
  return key.columns.length ? key.columns : [key.aliases[0]]
}
