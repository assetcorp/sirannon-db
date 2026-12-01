import type { SQLiteConnection } from '../driver/types.js'
import { STREAMED_ROWS_TABLE } from '../internal-tables.js'

export async function openStreamedRows(tx: SQLiteConnection) {
  await tx.exec(`CREATE TABLE IF NOT EXISTS "${STREAMED_ROWS_TABLE}" (key TEXT PRIMARY KEY) WITHOUT ROWID`)
  const select = await tx.prepare(`SELECT 1 FROM "${STREAMED_ROWS_TABLE}" WHERE key = ?`)
  const insert = await tx.prepare(`INSERT OR IGNORE INTO "${STREAMED_ROWS_TABLE}" (key) VALUES (?)`)
  return {
    has: async (key: string) => (await select.get(key)) !== undefined,
    add: async (keys: ReadonlySet<string>) => {
      for (const key of keys) await insert.run(key)
    },
    clear: () => tx.exec(`DELETE FROM "${STREAMED_ROWS_TABLE}"`),
  }
}
