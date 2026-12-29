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
const DEVICES = 400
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
  readonly columns = [...COLUMNS]
  private readonly orders = new Map<number, ExpectedOrder>()

  addColumn(column: string): void {
    this.columns.push(column)
    for (const order of this.orders.values()) if (order.data !== null) order.data = { ...order.data, [column]: null }
  }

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
    order.data = { ...Object.fromEntries(this.columns.map(column => [column, null])), ...order.data, ...values }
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

  async expectMatch({ base, path }: DeviceServer): Promise<void> {
    await this.pushFromDevice(base, 1)
    expect(storedOrders(path)).toEqual(this.expected.rows())
    expect(storedVersions(path)).toEqual(this.expected.versions())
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
    const every = this.expected.columns
    const columns = partial ? every.filter(column => column === 'id' || this.random(3) === 0) : every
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
    const every = this.expected.columns
    const columns = every.filter(column => column !== 'id' && this.random(3) === 0)
    const deletes = data !== null && this.random(4) === 0
    let values: Record<string, unknown> = {}
    if (deletes) await db.execute('DELETE FROM orders WHERE id = ?', [id])
    else if (data === null) {
      values = this.values(id, every)
      await db.execute(`INSERT INTO orders VALUES (${every.map(() => '?').join(', ')})`, Object.values(values))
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
    await writers.expectMatch(current)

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
        await writers.expectMatch(current)
      }
    }
    while (holdsTable(current.path, EARLIER_TABLE)) {
      if (Date.now() > deadline) throw new Error('Timed out waiting for the conversion to end')
      await pause(20)
    }
    expect(whileConverting).toBeGreaterThan(0)
    await writers.expectMatch(current)

    const { bytesAfter } = await current.db.compact()
    expect(bytesAfter).toBeLessThan(earlierBytes / 2)
    await writers.expectMatch(current)

    current = await restart(directory, () => undefined)
    for (let write = 0; write < 120; write++) await writers.write(current, 1 + (write % 12))
    await writers.expectMatch(current)
  })

  it('compacts the file of an earlier release that it has yet to convert, and keeps every version', async () => {
    const directory = mkdtempSync(join(tmpdir(), 'column-versions-'))
    const expected = new ExpectedOrders()
    const writers = new RandomWriters(77, expected)
    let current = await serve(directory)
    for (let write = 0; write < 160; write++) await writers.write(current, 1 + (write % 8))
    await writers.expectMatch(current)
    current = await restart(directory, path => storeAsEarlierRelease(path, expected))
    await current.db.compact()
    expect(holdsTable(current.path, EARLIER_TABLE)).toBe(false)
    expect(holdsTable(current.path, '_sirannon_column_versions')).toBe(false)
    await writers.expectMatch(current)
    for (let write = 0; write < 120; write++) await writers.write(current, 1 + (write % 8))
    await writers.expectMatch(current)
  })

  it('refuses a late device change to a table that the app drops before the conversion and creates again', async () => {
    const directory = mkdtempSync(join(tmpdir(), 'column-versions-'))
    const late = encodeHlc(Date.now(), 0, DEVICE)
    await pause(20)
    const { base, db, path } = await serve(directory)
    await db.execute("INSERT INTO orders VALUES (1, 'Kestrel Ltd', 'paid', 40, 'archived')")
    await db.execute('DROP TABLE orders')
    const firstSync = await push(base, wireBatch([deviceChange({ id: 1, txId: 'tx-first' })], { fromSeq: '1' }))
    expect(firstSync.status).toBe(200)
    const versions = storedVersions(path)
    expect(versions).toHaveLength(COLUMNS.length)
    destroyClients(server)
    await releaseServedRegistries()
    storeEarlierVersionLayout(path)

    server = await startDeviceServer({ directory, server: { authenticate: () => ({ userId: 'u_amara' }) } })
    const deadline = Date.now() + CONVERSION_DEADLINE_MS
    while (!holdsTable(path, '_sirannon_versions') || holdsTable(path, EARLIER_TABLE)) {
      if (Date.now() > deadline) throw new Error('Timed out waiting for the conversion to end')
      await pause(20)
    }
    expect(storedVersions(path)).toEqual(versions)
    await server.db.execute(ORDERS_DDL)
    await server.db.watch('orders')
    const order = { id: 1, customer: 'Late Ltd', status: 'open', total: 1, note: null }
    const change = deviceChange({ table: 'orders', id: 1, hlc: late, txId: 'tx-late', newData: order })
    const answer = await push(server.base, wireBatch([change], { fromSeq: '2' }))
    expect([answer.status, answer.body]).toEqual([200, { applied: 0, skipped: 1, conflicts: 0 }])
    expect(storedOrders(path)).toEqual([])
  })

  it('gives a new column a version only in the orders that a write reaches', async () => {
    const expected = new ExpectedOrders()
    const writers = new RandomWriters(4_242, expected)
    const current = await serve(mkdtempSync(join(tmpdir(), 'column-versions-')))
    for (let write = 0; write < 90; write++) await writers.write(current, 1 + (write % 9))
    for (const column of ['courier', 'pickup']) {
      await current.db.execute(`ALTER TABLE orders ADD COLUMN ${column} TEXT`)
      expected.addColumn(column)
      for (let write = 0; write < 90; write++) {
        await writers.write(current, 1 + (write % 9))
        await writers.expectMatch(current)
      }
    }
  })

  it('forgets the devices whose versions it no longer holds when it compacts', async () => {
    const current = await serve(mkdtempSync(join(tmpdir(), 'column-versions-')))
    const startedAt = Date.now() - DEVICES
    const changes = Array.from({ length: DEVICES }, (_, at) =>
      deviceChange({
        table: 'orders',
        id: 1,
        operation: at === 0 ? 'insert' : 'update',
        hlc: encodeHlc(startedAt + at, 0, `phone-${at}`),
        nodeId: DEVICE,
        txId: `tx-${at}`,
        newData: { id: 1, customer: 'Amara', status: `step ${at}`, total: at, note: null },
        oldData: at === 0 ? null : { id: 1, customer: 'Amara', status: `step ${at - 1}`, total: at - 1, note: null },
      }),
    )
    const answer = await push(current.base, wireBatch(changes, { fromSeq: '1' }))
    expect(answer.status).toBe(200)
    const versions = storedVersions(current.path)
    const devices = (): number =>
      readSqlite(current.path, "SELECT 1 FROM _sirannon_version_names WHERE name LIKE 'phone-%'").length
    expect(devices()).toBe(DEVICES)

    await current.db.compact()
    expect(devices()).toBe(1)
    expect(storedVersions(current.path)).toEqual(versions)
    expect(versions[0]).toContain(`phone-${DEVICES - 1}`)
  })
})
