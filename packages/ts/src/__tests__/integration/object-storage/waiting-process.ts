import { join } from 'node:path'
import { setTimeout as delay } from 'node:timers/promises'
import { Sirannon } from '../../../core/sirannon.js'
import { betterSqlite3 } from '../../../drivers/better-sqlite3/index.js'
import { memoryPageStore } from '../../helpers/page-stores.js'

export const WAITING_PROCESS_ENV = 'SIRANNON_WAITING_PROCESS'
export const ORDERS = 2000

export type WaitingAction = 'diagnostic report' | 'process exit'

interface DiagnosticReport {
  workers: unknown[]
}

async function waitForStore(action: WaitingAction, directory: string, sqliteBindingPath: string): Promise<void> {
  const store = memoryPageStore()
  const registry = new Sirannon({ driver: betterSqlite3({ objectStorage: true, sqliteBindingPath }) })
  const db = await registry.open('shop', join(directory, 'shop.db'), {
    connectionSettings: { cacheSizeKiB: 64 },
    storage: { store, name: 'shop', cacheBytes: 1024 * 1024 },
  })
  await db.execute('CREATE TABLE orders (id INTEGER PRIMARY KEY, note TEXT)')
  await db.execute(
    `INSERT INTO orders WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < ${ORDERS})
     SELECT i, hex(zeroblob(200)) FROM n`,
  )
  await db.uploadToStorage()
  await db.clearStorageCache()

  let open = () => {}
  const gate = new Promise<void>(resolve => {
    open = resolve
  })
  const reached = new Promise<void>(resolve => {
    store.beforeCall = call => {
      if (call !== 'readPieceRange') return
      resolve()
      return gate
    }
  })
  const answer = db.query<{ orders: number }>('SELECT count(note) AS orders FROM orders')
  await reached
  await delay(200)
  if (action === 'process exit') process.exit(0)
  const { workers } = process.report.getReport() as DiagnosticReport
  open()
  const [{ orders }] = await answer
  await registry.shutdown()
  process.stdout.write(JSON.stringify({ workers: workers.length, orders }))
}

const [action, directory, binding] = process.argv.slice(2)
if (process.env[WAITING_PROCESS_ENV] === '1' && directory && binding) {
  await waitForStore(action as WaitingAction, directory, binding)
}
