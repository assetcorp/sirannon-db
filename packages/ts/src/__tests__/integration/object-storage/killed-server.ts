import { appendFileSync } from 'node:fs'
import { join } from 'node:path'
import { setImmediate as nextTurn } from 'node:timers/promises'
import { restoreBackup } from '../../../backup/index.js'
import type { Database } from '../../../core/database.js'
import { Sirannon } from '../../../core/sirannon.js'
import type { PageStore } from '../../../core/storage/types.js'
import type { DatabaseOptions } from '../../../core/types.js'
import { betterSqlite3 } from '../../../drivers/better-sqlite3/index.js'
import { folderPageStore, type StoreCall } from '../../helpers/page-stores.js'

export const KILLED_SERVER_ENV = 'SIRANNON_KILLED_SERVER'
export const NOT_KILLED = 'the work ends before the kill'
export const SEEDED_ORDERS = 4000
export const FIRST_KEY = Buffer.alloc(32, 7)
export const SECOND_KEY = Buffer.alloc(32, 9)

export type ServerWork = 'writes' | 'move in' | 'move out' | 'key change' | 'compaction' | 'restore'

export interface KillPoint {
  work: ServerWork
  call: StoreCall
  count: number
  when: 'before' | 'after'
}

export function noteOf(id: number): string {
  return `order ${id} ${'x'.repeat((id * 37) % 700)}`
}

export function pathsIn(directory: string) {
  return {
    disk: join(directory, 'shop.db'),
    store: join(directory, 'store'),
    backups: join(directory, 'backups'),
    acknowledged: join(directory, 'acknowledged.txt'),
  }
}

export function serverOptions(store: PageStore, key: Uint8Array): DatabaseOptions {
  return {
    connectionSettings: { cacheSizeKiB: 64 },
    encryption: { key: () => Uint8Array.from(key) },
    storage: { store, name: 'shop', cacheBytes: 512 * 1024, uploadIntervalMs: 20 },
  }
}

function killedAt(store: PageStore, { call, count, when }: KillPoint, isArmed: () => boolean): PageStore {
  let calls = 0
  const original = store[call] as (...args: unknown[]) => Promise<unknown>
  const replacement = async (...args: unknown[]) => {
    const isLast = isArmed() && ++calls === count
    if (isLast && when === 'before') process.kill(process.pid, 'SIGKILL')
    const answer = await original.apply(store, args)
    if (isLast) process.kill(process.pid, 'SIGKILL')
    return answer
  }
  return { ...store, [call]: replacement }
}

async function writeUntilKilled(db: Database, acknowledged: string): Promise<never> {
  const [{ newest }] = await db.query<{ newest: number }>('SELECT max(id) AS newest FROM orders')
  for (let id = Number(newest) + 1; ; id++) {
    await db.execute('INSERT INTO orders VALUES (?, ?)', [id, noteOf(id)])
    appendFileSync(acknowledged, `${id}\n`)
    await nextTurn()
  }
}

async function serveUntilKilled(directory: string, binding: string, point: KillPoint): Promise<void> {
  const { disk, store: storeDirectory, backups, acknowledged } = pathsIn(directory)
  let isArmed = () => false
  const store = killedAt(await folderPageStore(storeDirectory), point, () => isArmed())
  const driver = betterSqlite3({ objectStorage: true, encryption: true, sqliteBindingPath: binding })
  const { storage, ...ordinary } = serverOptions(store, FIRST_KEY)
  if (point.work === 'restore') {
    isArmed = () => true
    await restoreBackup({
      destination: await folderPageStore(backups),
      driver,
      destPath: disk,
      encryption: ordinary.encryption,
      storage,
      replaceExisting: true,
    })
    return
  }
  const db = await new Sirannon({ driver }).open(
    'shop',
    disk,
    point.work === 'move in' ? ordinary : { ...ordinary, storage },
  )
  const writes = writeUntilKilled(db, acknowledged)
  isArmed = () => point.work !== 'move out' || db.storageStatus()?.state === 'leaving'
  if (point.work === 'move in' || point.work === 'move out') {
    await Promise.race([db.changeStorage(point.work === 'move in' ? (storage ?? null) : null), writes])
    return
  }
  if (point.work === 'compaction') await Promise.race([db.compact(), writes])
  if (point.work === 'key change') {
    await Promise.race([db.changeEncryption({ key: () => Uint8Array.from(SECOND_KEY) }), writes])
  }
  await writes
}

const [directory, binding, point] = process.argv.slice(2)
if (process.env[KILLED_SERVER_ENV] === '1' && directory && binding && point) {
  await serveUntilKilled(directory, binding, JSON.parse(point) as KillPoint)
  process.stdout.write(NOT_KILLED)
  process.exit(0)
}
