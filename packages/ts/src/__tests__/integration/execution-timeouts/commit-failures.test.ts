import { mkdtempSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { describe, expect, it } from 'vitest'
import { Sirannon } from '../../../core/sirannon.js'
import { betterSqlite3 } from '../../../drivers/better-sqlite3/index.js'
import { builtSirannonSqliteBindingPath, SIRANNON_SQLITE_REQUIRED } from '../../helpers/sirannon-sqlite.js'

const binding = builtSirannonSqliteBindingPath()

describe.skipIf(binding === null && !SIRANNON_SQLITE_REQUIRED)('limited write commit failures', () => {
  it('reports a transaction error and rolls back a deferred foreign-key violation', async () => {
    const directory = mkdtempSync(join(tmpdir(), 'sirannon-commit-deadline-'))
    const path = join(directory, 'ledger.db')
    const sirannon = new Sirannon({
      driver: betterSqlite3({ executionTimeouts: true, sqliteBindingPath: binding ?? undefined }),
    })
    try {
      const db = await sirannon.open('ledger', path)
      await db.execute('CREATE TABLE accounts (id INTEGER PRIMARY KEY)')
      await db.execute(
        'CREATE TABLE entries (account_id INTEGER REFERENCES accounts(id) DEFERRABLE INITIALLY DEFERRED)',
      )
      await expect(
        db.execute('INSERT INTO entries VALUES (?)', [1], { executionTimeoutMs: 1000 }),
      ).rejects.toMatchObject({ code: 'TRANSACTION_ERROR', name: 'TransactionError' })
      const oracle = new DatabaseSync(path, { readOnly: true })
      try {
        expect(oracle.prepare('SELECT account_id FROM entries').all()).toEqual([])
        await db.execute('INSERT INTO accounts VALUES (?)', [2])
        await db.execute('INSERT INTO entries VALUES (?)', [2], { executionTimeoutMs: 1000 })
        expect(oracle.prepare('SELECT account_id FROM entries').all()).toEqual([{ account_id: 2 }])
      } finally {
        oracle.close()
      }
    } finally {
      await sirannon.shutdown()
    }
  })
})
