import { mkdtempSync, statSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import BetterSqlite3 from 'better-sqlite3'
import { afterEach, describe, expect, it } from 'vitest'
import { encodeHlc } from '../lib/device-sync-oracle.js'
import { readSqlite, releaseServedRegistries } from '../lib/served-registry.js'
import {
  DEVICE,
  type DeviceServer,
  destroyClients,
  deviceChange,
  OTHER_DEVICE,
  pause,
  push,
  startDeviceServer,
  storeEarlierVersionLayout,
  wireBatch,
} from './harness.js'

const ORDERS_DDL =
  'CREATE TABLE IF NOT EXISTS orders (id INTEGER PRIMARY KEY, customer TEXT, status TEXT, total INTEGER, note TEXT)'
const COLUMNS = ['id', 'customer', 'status', 'total', 'note']
const ARCHIVED_ORDERS = 6_000
const CONVERSION_DEADLINE_MS = 30_000
const EARLIER_TABLE = '_sirannon_earlier_column_versions'

interface Version {
  hlc: string
  nodeId: string
}

interface ExpectedOrder {
  data: Record<string, unknown> | null
  versions: Map<string, Version>
}

let server: DeviceServer | undefined

afterEach(async () => {
  destroyClients(server)
  server = undefined
  await releaseServedRegistries()
})

function seededRandom(seed: number): (below: number) => number {
  let state = seed
  return below => {
    state = (Math.imul(state, 1_103_515_245) + 12_345) >>> 0
    return Math.floor((state / 2 ** 32) * below)
  }
}

async function serve(directory: string): Promise<DeviceServer> {
  server = await startDeviceServer({ directory, server: { authenticate: () => ({ userId: 'u_amara' }) } })
  await server.db.execute(ORDERS_DDL)
  await server.db.watch('orders')
  return server
}

async function restart(directory: string, betweenProcesses: (path: string) => void): Promise<DeviceServer> {
  const path = server?.path ?? ''
  destroyClients(server)
  await releaseServedRegistries()
  betweenProcesses(path)
  return serve(directory)
}

function storedVersions(path: string): string[] {
  return readSqlite<{ row_id: string; column_name: string; hlc: string; node_id: string }>(
    path,
    "SELECT row_id, column_name, hlc, node_id FROM _sirannon_column_versions WHERE table_name = 'orders'",
  )
    .map(entry => `${entry.row_id}|${entry.column_name}|${entry.hlc}|${entry.node_id}`)
    .sort()
}

class ExpectedOrders {
  private readonly orders = new Map<number, ExpectedOrder>()

  order(id: number): ExpectedOrder {
    const known = this.orders.get(id)
    if (known) return known
    const absent: ExpectedOrder = { data: null, versions: new Map() }
    this.orders.set(id, absent)
    return absent
  }

  latest(id: number): string {
    return [...this.order(id).versions.values()].reduce((latest, { hlc }) => (hlc > latest ? hlc : latest), '')
  }

  write(id: number, values: Record<string, unknown>, version: Version): void {
    const order = this.order(id)
    order.data = { ...Object.fromEntries(COLUMNS.map(column => [column, null])), ...order.data, ...values }
    for (const column of Object.keys(values)) order.versions.set(column, version)
  }

  remove(id: number, version: Version, keepsVersions: boolean): void {
    const order = this.order(id)
    order.data = null
    if (!keepsVersions) order.versions.clear()
    order.versions.set('', version)
  }

  rows(): Record<string, unknown>[] {
    return [...this.orders.entries()].sort(([a], [b]) => a - b).flatMap(([, { data }]) => (data === null ? [] : [data]))
  }

  entries(): { id: number; column: string; version: Version }[] {
    return [...this.orders.entries()].flatMap(([id, { versions }]) =>
      [...versions].map(([column, version]) => ({ id, column, version })),
    )
  }

  versions(): string[] {
    return this.entries()
      .map(({ id, column, version }) => `${id}|${column}|${version.hlc}|${version.nodeId}`)
      .sort()
  }
}

function storeAsEarlierRelease(path: string, expected: ExpectedOrders): void {
  storeEarlierVersionLayout(path)
  const raw = new BetterSqlite3(path, { fileMustExist: true })
  try {
    raw.exec('DELETE FROM _sirannon_column_versions')
    const insert = raw.prepare('INSERT INTO _sirannon_column_versions VALUES (?, ?, ?, ?, ?)')
    raw.transaction(() => {
      for (const { id, column, version } of expected.entries())
        insert.run('orders', String(id), column, version.hlc, version.nodeId)
    })()
  } finally {
    raw.close()
  }
}

class RandomWriters {
  private readonly random: (below: number) => number
  private seq = 0

  constructor(
    seed: number,
    private readonly expected: ExpectedOrders,
  ) {
    this.random = seededRandom(seed)
  }

  async write(target: DeviceServer, id: number): Promise<void> {
    if (this.random(3) === 0) await this.writeOnServer(target, id)
    else await this.pushFromDevice(target.base, id)
  }

  private values(id: number, columns: readonly string[]): Record<string, unknown> {
    const value = (column: string): unknown => {
      if (column === 'id') return id
      return column === 'total' ? this.random(1_000) : `${column} ${this.random(1_000)}`
    }
    return Object.fromEntries(columns.map(column => [column, value(column)]))
  }

  private async pushFromDevice(base: string, id: number): Promise<void> {
    const nodeId = this.random(2) === 0 ? DEVICE : OTHER_DEVICE
    const seq = ++this.seq
    const hlc = encodeHlc(Date.now() - this.random(40), seq % 65_536, nodeId)
    const version = { hlc, nodeId }
    const order = this.expected.order(id)
    const latest = this.expected.latest(id)
    const operation = (['insert', 'update', 'update', 'delete'] as const)[this.random(4)]
    const partial = operation === 'update' && order.data !== null
    const columns = partial ? COLUMNS.filter(column => column === 'id' || this.random(3) === 0) : COLUMNS
    const values = this.values(id, columns)
    const change = deviceChange({
      table: 'orders',
      id,
      operation,
      hlc,
      nodeId,
      txId: `tx-${seq}`,
      newData: operation === 'delete' ? null : values,
      oldData: operation === 'insert' ? null : (order.data ?? { id }),
    })
    const answer = await push(base, wireBatch([change], { fromSeq: String(seq) }))
    expect(answer.status).toBe(200)

    const wins = order.data === null && latest === '' ? operation !== 'update' : hlc > latest
    if (operation === 'delete') {
      if (order.data !== null && wins) this.expected.remove(id, version, false)
      else if (order.data === null && hlc > (order.versions.get('')?.hlc ?? '')) this.expected.remove(id, version, true)
    } else if (wins) this.expected.write(id, values, version)
    const outcome = answer.body as { applied: number }
    expect([seq, outcome.applied]).toEqual([seq, wins || (operation === 'delete' && order.data === null) ? 1 : 0])
  }

  private async writeOnServer({ db, path }: DeviceServer, id: number): Promise<void> {
    const { data } = this.expected.order(id)
    const columns = COLUMNS.filter(column => column !== 'id' && this.random(3) === 0)
    const deletes = data !== null && this.random(4) === 0
    let values: Record<string, unknown> = {}
    if (deletes) await db.execute('DELETE FROM orders WHERE id = ?', [id])
    else if (data === null) {
      values = this.values(id, COLUMNS)
      await db.execute('INSERT INTO orders VALUES (?, ?, ?, ?, ?)', Object.values(values))
    } else {
      values = Object.fromEntries(
        Object.entries(this.values(id, columns)).filter(([column, value]) => value !== data[column]),
      )
      if (Object.keys(values).length === 0) return
      const assignments = Object.keys(values).map(column => `${column} = ?`)
      await db.execute(`UPDATE orders SET ${assignments.join(', ')} WHERE id = ?`, [...Object.values(values), id])
    }
    const [logged] = readSqlite<{ hlc: string; node_id: string }>(
      path,
      'SELECT hlc, node_id FROM _sirannon_changes WHERE row_id = ? ORDER BY seq DESC LIMIT 1',
      [String(id)],
    )
    const version = { hlc: logged.hlc, nodeId: logged.node_id }
    if (deletes) this.expected.remove(id, version, true)
    else this.expected.write(id, values, version)
  }
}

function storedOrders(path: string): Record<string, unknown>[] {
  return readSqlite<Record<string, unknown>>(path, 'SELECT * FROM orders ORDER BY id').map(row => ({
    ...row,
    id: Number(row.id),
    total: row.total === null ? null : Number(row.total),
  }))
}

function holdsTable(path: string, table: string): boolean {
  return readSqlite(path, "SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = ?", [table]).length > 0
}

describe('the version of each column on a server that accepts device sync', () => {
  it('keeps every version and every outcome while it converts the file of an earlier release under writes', async () => {
    const directory = mkdtempSync(join(tmpdir(), 'column-versions-'))
    const expected = new ExpectedOrders()
    const writers = new RandomWriters(20_261_229, expected)
    const matches = (path: string): void => {
      expect(storedOrders(path)).toEqual(expected.rows())
      expect(storedVersions(path)).toEqual(expected.versions())
    }

    let current = await serve(directory)
    await current.db.execute(
      `WITH RECURSIVE ids(id) AS (SELECT 101 UNION ALL SELECT id + 1 FROM ids WHERE id < ${100 + ARCHIVED_ORDERS})
       INSERT INTO orders SELECT id, 'customer ' || id, 'paid', id, 'archived' FROM ids`,
    )
    const [archived] = readSqlite<{ hlc: string; node_id: string }>(
      current.path,
      'SELECT hlc, node_id FROM _sirannon_changes ORDER BY seq DESC LIMIT 1',
    )
    for (let id = 101; id <= 100 + ARCHIVED_ORDERS; id++) {
      const order = { id, customer: `customer ${id}`, status: 'paid', total: id, note: 'archived' }
      expected.write(id, order, { hlc: archived.hlc, nodeId: archived.node_id })
    }
    for (let write = 0; write < 250; write++) await writers.write(current, 1 + (write % 12))
    matches(current.path)

    current = await restart(directory, path => storeAsEarlierRelease(path, expected))
    const earlierBytes = statSync(current.path).size
    expect(holdsTable(current.path, '_sirannon_versions')).toBe(false)
    const deadline = Date.now() + CONVERSION_DEADLINE_MS
    let whileConverting = 0
    for (let write = 0; write < 250 || !holdsTable(current.path, '_sirannon_versions'); write++) {
      if (Date.now() > deadline) throw new Error('Timed out waiting for the conversion to start')
      await writers.write(current, write % 3 === 0 ? 101 + ((write * 37) % ARCHIVED_ORDERS) : 1 + (write % 12))
      if (holdsTable(current.path, EARLIER_TABLE)) {
        whileConverting++
        matches(current.path)
      }
    }
    while (holdsTable(current.path, EARLIER_TABLE)) {
      if (Date.now() > deadline) throw new Error('Timed out waiting for the conversion to end')
      await pause(20)
    }
    expect(whileConverting).toBeGreaterThan(0)
    matches(current.path)

    const { bytesAfter } = await current.db.compact()
    expect(bytesAfter).toBeLessThan(earlierBytes / 2)
    matches(current.path)

    current = await restart(directory, () => undefined)
    for (let write = 0; write < 120; write++) await writers.write(current, 1 + (write % 12))
    matches(current.path)
  })

  it('compacts the file of an earlier release that it has yet to convert, and keeps every version', async () => {
    const directory = mkdtempSync(join(tmpdir(), 'column-versions-'))
    const expected = new ExpectedOrders()
    const writers = new RandomWriters(77, expected)
    let current = await serve(directory)
    for (let write = 0; write < 160; write++) await writers.write(current, 1 + (write % 8))
    current = await restart(directory, path => storeAsEarlierRelease(path, expected))
    await current.db.compact()
    expect(holdsTable(current.path, EARLIER_TABLE)).toBe(false)
    expect(holdsTable(current.path, '_sirannon_column_versions')).toBe(false)
    expect(storedVersions(current.path)).toEqual(expected.versions())
    for (let write = 0; write < 120; write++) await writers.write(current, 1 + (write % 8))
    expect(storedOrders(current.path)).toEqual(expected.rows())
    expect(storedVersions(current.path)).toEqual(expected.versions())
  })
})
