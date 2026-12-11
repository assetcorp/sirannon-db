import { expect, it } from 'vitest'
import { Sirannon } from '../../../core/sirannon.js'
import { betterSqlite3 } from '../../../drivers/better-sqlite3/index.js'
import { rowExpiry } from '../../../row-expiry/index.js'
import { errorsOf, eventually, readRows } from '../lib/replication-scene.js'
import { PRIMARY, REPLICA, ready, SECOND_REPLICA, sceneForEachTest, THIRD_REPLICA } from './harness.js'

const handle = sceneForEachTest()

const SESSION_MIGRATIONS = [
  { version: 1, name: 'create_sessions', up: 'CREATE TABLE sessions (id INTEGER PRIMARY KEY, expires_at INTEGER)' },
  {
    version: 2,
    name: 'expire_sessions',
    up: "CREATE INDEX sessions_expires_at ON sessions (expires_at); PRAGMA sirannon_expire_rows = 'sessions(expires_at, milliseconds)'",
  },
]
const SESSIONS_RULE = [{ table_name: 'sessions', column_name: 'expires_at', unit: 'milliseconds' }]
const EXPIRED_SESSIONS = 2500
const LONG_LIVED_SESSION = 3002
const NEVER_EXPIRING_SESSION = 3003
const SWEEP_DEADLINE_MS = 75_000
const TEST_TIMEOUT_MS = 400_000

function sessionIds(path: string): number[] {
  try {
    return readRows(path, 'SELECT id FROM sessions ORDER BY id').map(row => Number(row.id))
  } catch {
    return []
  }
}

function expiryRules(path: string): unknown[] {
  try {
    return readRows(path, 'SELECT table_name, column_name, unit FROM _sirannon_expiry_rules')
  } catch {
    return []
  }
}

function holdsOnly(path: string, expected: number[]): boolean {
  return JSON.stringify(sessionIds(path)) === JSON.stringify(expected)
}

function sleep(ms: number): Promise<void> {
  return new Promise(resolve => setTimeout(resolve, ms))
}

it(
  'replicates an expiry rule, deletes expired rows only through the primary, and copies the rule to a joiner',
  { timeout: TEST_TIMEOUT_MS },
  async () => {
    const { scene } = handle
    const withExpiry = { registryOptions: { rowExpiry: rowExpiry() } }
    const primary = await scene.primary(PRIMARY, withExpiry)
    const replica = await scene.replica(REPLICA, { port: primary.port, ...withExpiry })
    await ready(replica)

    await primary.db.migrate(SESSION_MIGRATIONS)
    await eventually(() => expiryRules(replica.dbPath).length === 1, 'the rule on the replica')
    expect(expiryRules(replica.dbPath)).toEqual(SESSIONS_RULE)

    const now = Date.now()
    const rows: unknown[][] = []
    for (let id = 1; id <= EXPIRED_SESSIONS; id++) rows.push([id, now - 1000])
    rows.push([3001, now + 1500], [LONG_LIVED_SESSION, now + 3_600_000], [NEVER_EXPIRING_SESSION, null])
    await primary.db.executeBatch('INSERT INTO sessions (id, expires_at) VALUES (?, ?)', rows)
    await eventually(() => sessionIds(replica.dbPath).length === rows.length, 'the replica to hold every row')

    const survivors = [LONG_LIVED_SESSION, NEVER_EXPIRING_SESSION]
    await eventually(
      () => holdsOnly(primary.dbPath, survivors),
      'the primary to delete expired rows',
      SWEEP_DEADLINE_MS,
    )
    await eventually(() => holdsOnly(replica.dbPath, survivors), 'the replica to apply the deletes')

    const joiner = await scene.replica(SECOND_REPLICA, { port: primary.port, ...withExpiry })
    await ready(joiner)
    expect(expiryRules(joiner.dbPath)).toEqual(SESSIONS_RULE)
    expect(sessionIds(joiner.dbPath)).toEqual(survivors)

    const unprepared = await scene.replica(THIRD_REPLICA, { port: primary.port })
    await eventually(
      () => errorsOf(unprepared).some(event => (event.error as { code?: string }).code === 'ROW_EXPIRY_NOT_LOADED'),
      'a joiner without rowExpiry to refuse the copy',
    )
    expect(expiryRules(unprepared.dbPath)).toEqual([])
    await scene.stop(unprepared)

    await primary.db.execute('INSERT INTO sessions (id, expires_at) VALUES (?, ?)', [4001, Date.now() + 800])
    await eventually(() => sessionIds(replica.dbPath).includes(4001), 'the replica to hold row 4001')
    const stored = await scene.stop(replica)
    await sleep(1200)
    const standalone = new Sirannon({ driver: betterSqlite3(), rowExpiry: rowExpiry() })
    try {
      await standalone.open('reopened-replica', stored.dbPath)
      await sleep(1500)
      expect(sessionIds(stored.dbPath)).toContain(4001)
    } finally {
      await standalone.shutdown()
    }
  },
)
