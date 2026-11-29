import { mkdtempSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { describe, expect, it } from 'vitest'
import { Sirannon } from '../../../core/sirannon.js'
import { betterSqlite3 } from '../../../drivers/better-sqlite3/index.js'
import { builtSirannonSqliteBindingPath, SIRANNON_SQLITE_REQUIRED } from '../../helpers/sirannon-sqlite.js'

const binding = builtSirannonSqliteBindingPath()
const LIMIT_MS = 60
const PARAMETER_DELAY_MS = LIMIT_MS * 2

describe.skipIf(binding === null && !SIRANNON_SQLITE_REQUIRED)('a deadline between batch statements', () => {
  it('refuses the next statement after parameter preparation consumes the deadline', async () => {
    const directory = mkdtempSync(join(tmpdir(), 'sirannon-batch-deadline-'))
    const path = join(directory, 'ledger.db')
    const sirannon = new Sirannon({
      driver: betterSqlite3({ executionTimeouts: true, sqliteBindingPath: binding ?? undefined }),
    })
    const wait = new Int32Array(new SharedArrayBuffer(4))
    let reachedLaterRow = false
    try {
      const db = await sirannon.open('ledger', path)
      await db.execute('CREATE TABLE ledger (entry TEXT NOT NULL)')
      await expect(
        db.executeBatch(
          'INSERT INTO ledger VALUES (@entry)',
          [
            { entry: 'before-deadline' },
            {
              get entry() {
                Atomics.wait(wait, 0, 0, PARAMETER_DELAY_MS)
                return 'past-deadline'
              },
            },
            {
              get entry() {
                reachedLaterRow = true
                return 'later-row'
              },
            },
          ],
          { executionTimeoutMs: LIMIT_MS },
        ),
      ).rejects.toMatchObject({ code: 'EXECUTION_TIMEOUT' })
      expect(reachedLaterRow).toBe(false)
      await db.execute('INSERT INTO ledger VALUES (?)', ['after-timeout'])
      const oracle = new DatabaseSync(path, { readOnly: true })
      try {
        expect(oracle.prepare('SELECT entry FROM ledger').all()).toEqual([{ entry: 'after-timeout' }])
      } finally {
        oracle.close()
      }
    } finally {
      await sirannon.shutdown()
    }
  })
})
