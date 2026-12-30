import { spawn } from 'node:child_process'
import { existsSync, mkdtempSync, readdirSync, readFileSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { dirname, join } from 'node:path'
import { fileURLToPath } from 'node:url'
import { afterEach, beforeEach, describe, expect, it } from 'vitest'
import type { Database } from '../../../core/database.js'
import { Sirannon } from '../../../core/sirannon.js'
import type { StorageOptions } from '../../../core/storage/types.js'
import { readWithIndependentAegis } from '../../helpers/independent-aegis.js'
import { readFromPieces } from '../../helpers/independent-piece-reader.js'
import { folderPageStore } from '../../helpers/page-stores.js'
import { binding, EVERY_ORDER, type OrderRow, storedDriver } from './harness.js'
import {
  FIRST_KEY,
  KILLED_SERVER_ENV,
  type KillPoint,
  NOT_KILLED,
  noteOf,
  pathsIn,
  SECOND_KEY,
  SEEDED_ORDERS,
  type ServerWork,
  serverOptions,
} from './killed-server.js'

const HERE = dirname(fileURLToPath(import.meta.url))
const PACKAGE_ROOT = join(HERE, '..', '..', '..', '..')
const BACKED_UP_ORDERS = 2500

const KILLS: Record<Exclude<ServerWork, 'restore'>, Omit<KillPoint, 'work'>[]> = {
  writes: [
    { call: 'writePieceIfAbsent', count: 1, when: 'before' },
    { call: 'writePieceIfAbsent', count: 3, when: 'after' },
    { call: 'deletePiece', count: 1, when: 'after' },
  ],
  'move in': [
    { call: 'listPieces', count: 1, when: 'after' },
    { call: 'writePieceIfAbsent', count: 1, when: 'after' },
    { call: 'writePieceIfAbsent', count: 2, when: 'after' },
  ],
  'move out': [
    { call: 'readPieceRange', count: 1, when: 'before' },
    { call: 'readPieceRange', count: 1, when: 'after' },
  ],
  compaction: [
    { call: 'writePieceIfAbsent', count: 1, when: 'after' },
    { call: 'writePieceIfAbsent', count: 4, when: 'after' },
    { call: 'deletePiece', count: 2, when: 'after' },
  ],
  'key change': [
    { call: 'writePieceIfAbsent', count: 1, when: 'after' },
    { call: 'writePieceIfAbsent', count: 4, when: 'after' },
    { call: 'deletePiece', count: 2, when: 'after' },
  ],
}

const RESTORE_KILLS: Omit<KillPoint, 'work'>[] = [
  { call: 'writePieceIfAbsent', count: 1, when: 'after' },
  { call: 'writePieceIfAbsent', count: 2, when: 'after' },
  { call: 'writePieceIfAbsent', count: 3, when: 'after' },
  { call: 'deletePiece', count: 1, when: 'after' },
]

async function killDuring(directory: string, point: KillPoint): Promise<void> {
  const script = join(HERE, 'killed-server.ts')
  const child = spawn(process.execPath, ['--import', 'tsx', script, directory, binding ?? '', JSON.stringify(point)], {
    cwd: PACKAGE_ROOT,
    env: { ...process.env, [KILLED_SERVER_ENV]: '1' },
    timeout: 40_000,
  })
  let output = ''
  child.stdout.on('data', chunk => {
    output += chunk
  })
  child.stderr.on('data', chunk => {
    output += chunk
  })
  const signal = await new Promise(resolve => child.once('close', (_, closedBy) => resolve(closedBy)))
  expect(output).not.toContain(NOT_KILLED)
  expect(signal, output).toBe('SIGKILL')
}

async function openWithEither(
  registry: Sirannon,
  disk: string,
  storage: StorageOptions | undefined,
): Promise<{ db: Database; key: Uint8Array }> {
  const failures: unknown[] = []
  for (const key of [FIRST_KEY, SECOND_KEY]) {
    try {
      const encryption = { key: () => Uint8Array.from(key) }
      return { db: await registry.open('shop', disk, { encryption, ...(storage && { storage }) }), key }
    } catch (err) {
      failures.push(err)
    }
  }
  throw new AggregateError(failures, failures.map(String).join('; '))
}

function expectEveryOrder(rows: readonly OrderRow[], acknowledged: readonly number[]): void {
  const notes = new Map(rows.map(({ id, note }) => [Number(id), note]))
  expect([...notes].filter(([id, note]) => note !== noteOf(id))).toEqual([])
  expect(acknowledged.filter(id => !notes.has(id))).toEqual([])
  for (let id = 1; id <= SEEDED_ORDERS; id++) if (!notes.has(id)) throw new Error(`Order ${id} is missing`)
}

describe.skipIf(binding === null)('a server that the system kills during its work on a stored database', () => {
  let directory = ''
  let registries: Sirannon[] = []

  beforeEach(() => {
    directory = mkdtempSync(join(tmpdir(), 'sirannon-killed-server-'))
    registries = []
  })

  afterEach(async () => {
    await Promise.all(registries.map(registry => registry.shutdown()))
    rmSync(directory, { recursive: true, force: true })
  })

  const start = (): Sirannon => {
    const registry = new Sirannon({ driver: storedDriver() })
    registries.push(registry)
    return registry
  }

  const seed = async (db: Database, count: number) => {
    await db.execute('CREATE TABLE orders (id INTEGER PRIMARY KEY, note TEXT NOT NULL)')
    await db.transaction(async tx => {
      for (let id = 1; id <= count; id++) await tx.execute('INSERT INTO orders VALUES (?, ?)', [id, noteOf(id)])
    })
  }

  const points = Object.entries(KILLS).flatMap(([work, kills]) =>
    kills.map(kill => ({ work: work as ServerWork, ...kill })),
  )

  it.each(points)('keeps each confirmed write when it dies $when $call $count of $work', async point => {
    const paths = pathsIn(directory)
    const store = await folderPageStore(paths.store)
    const { storage, ...ordinary } = serverOptions(store, FIRST_KEY)
    const first = start()
    await seed(
      await first.open('shop', paths.disk, point.work === 'move in' ? ordinary : { ...ordinary, storage }),
      SEEDED_ORDERS,
    )
    await first.shutdown()
    await killDuring(directory, point)
    const acknowledged = existsSync(paths.acknowledged)
      ? readFileSync(paths.acknowledged, 'utf8').trim().split('\n').filter(Boolean).map(Number)
      : []

    const second = start()
    const { db, key } = await openWithEither(second, paths.disk, storage)
    expectEveryOrder(await db.query<OrderRow>(EVERY_ORDER), acknowledged)
    expect(await db.query('PRAGMA integrity_check')).toEqual([{ integrity_check: 'ok' }])
    if (point.work === 'move out') {
      await expect.poll(() => db.storageStatus(), { timeout: 20_000 }).toBeNull()
      await second.shutdown()
      expectEveryOrder(readWithIndependentAegis<OrderRow>(paths.disk, key, EVERY_ORDER), acknowledged)
      return
    }
    await db.uploadToStorage()
    expectEveryOrder(readFromPieces<OrderRow>(await store.piecesOf('shop'), key, EVERY_ORDER), acknowledged)
    await second.shutdown()
    expect(readdirSync(directory).filter(file => file.includes('.sirannon-'))).toEqual([])

    const third = start()
    const elsewhere = await openWithEither(third, join(directory, 'elsewhere.db'), storage)
    expectEveryOrder(await elsewhere.db.query<OrderRow>(EVERY_ORDER), acknowledged)
    await elsewhere.db.changeStorage(null)
    await third.shutdown()
    const file = readWithIndependentAegis<OrderRow>(join(directory, 'elsewhere.db'), key, EVERY_ORDER)
    expectEveryOrder(file, acknowledged)
  }, 90_000)

  it.each(
    RESTORE_KILLS,
  )('holds the earlier or the restored rows when it dies $when $call $count of a restore', async kill => {
    const paths = pathsIn(directory)
    const store = await folderPageStore(paths.store)
    const options = serverOptions(store, FIRST_KEY)
    const first = start()
    await seed(await first.open('shop', paths.disk, options), 40)
    const source = await first.open('source', join(directory, 'source.db'), {
      encryption: options.encryption,
      backups: { destination: await folderPageStore(paths.backups), intervalMs: 60_000 },
    })
    await seed(source, BACKED_UP_ORDERS)
    await source.captureBackupChanges()
    await first.shutdown()
    await killDuring(directory, { work: 'restore', ...kill })

    const second = start()
    const { db } = await openWithEither(second, paths.disk, options.storage)
    const rows = await db.query<OrderRow>(EVERY_ORDER)
    expect([40, BACKED_UP_ORDERS]).toContain(rows.length)
    expect(rows.filter(({ id, note }) => note !== noteOf(Number(id)))).toEqual([])
    await db.execute('INSERT INTO orders VALUES (?, ?)', [900_001, noteOf(900_001)])
    await db.uploadToStorage()
    const stored = readFromPieces<OrderRow>(await store.piecesOf('shop'), FIRST_KEY, EVERY_ORDER)
    expect(stored).toEqual([...rows, { id: 900_001, note: noteOf(900_001) }])
  }, 90_000)
})
