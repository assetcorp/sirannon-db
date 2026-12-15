import { afterEach, describe, expect, it } from 'vitest'
import type { RemoteDatabase } from '../../../client/index.js'
import { SirannonClient } from '../../../client/index.js'
import { createServer } from '../../../server/index.js'
import { RawSocket, readSqlite, within } from '../lib/served-registry.js'
import {
  closeLater,
  DATABASE_ID,
  INSERT_ORDER,
  pause,
  releaseClientServers,
  type ServedShop,
  servedShop,
  storedCustomers,
} from './harness.js'

afterEach(releaseClientServers)

function codeOf(promise: Promise<unknown>): Promise<string> {
  return promise.then(
    () => 'resolved',
    (err: { code?: string }) => err.code ?? 'none',
  )
}

function remote(shop: ServedShop, transport: 'websocket' | 'http' = 'websocket'): RemoteDatabase {
  const client = new SirannonClient(shop.served.base, { autoReconnect: false, transport })
  closeLater(() => client.close())
  return client.database(DATABASE_ID)
}

async function rawSocket(shop: ServedShop): Promise<RawSocket> {
  return RawSocket.open(`${shop.served.wsBase}/db/${DATABASE_ID}`)
}

describe('interactive transactions through the published client', () => {
  it('commits writes that depend on an earlier read, and rolls back a callback that rejects', async () => {
    const shop = await servedShop()
    const db = remote(shop)

    const before = await db.transaction(async tx => {
      const [row] = await tx.query<{ total: number }>('SELECT total FROM orders WHERE customer = ?', ['ama'])
      await tx.execute('UPDATE orders SET total = ? WHERE customer = ?', [(row?.total ?? 0) + 5, 'ama'])
      return row?.total
    })
    expect(before).toBe(10)
    expect(readSqlite(shop.path, "SELECT total FROM orders WHERE customer = 'ama'")).toEqual([{ total: 15n }])

    let escaped: { execute(sql: string, params?: unknown[]): Promise<unknown> } | undefined
    await expect(
      db.transaction(async tx => {
        escaped = tx
        await tx.execute(INSERT_ORDER, ['ghost', 60])
        throw new Error('the order was cancelled')
      }),
    ).rejects.toThrow('the order was cancelled')
    expect(storedCustomers(shop.path)).toEqual(['ama', 'kofi'])
    expect(await codeOf(escaped?.execute(INSERT_ORDER, ['late', 1]) ?? Promise.resolve())).toBe('TRANSACTION_CLOSED')

    await db.transaction(async tx => {
      await tx.execute('SAVEPOINT draft')
      await tx.execute(INSERT_ORDER, ['draft', 70])
      await tx.execute('ROLLBACK TO draft')
      await tx.execute('RELEASE draft')
      await tx.execute(INSERT_ORDER, ['kept', 80])
      expect(await codeOf(tx.execute('RELEASE missing'))).toBe('QUERY_ERROR')
    })
    expect(storedCustomers(shop.path)).toEqual(['ama', 'kofi', 'kept'])
  })

  it('makes concurrent writers wait behind an open transaction, and then commits every one of them', async () => {
    const shop = await servedShop({ customers: [] })
    const holder = remote(shop)
    const others = remote(shop)

    const held = holder.transaction(async tx => {
      await tx.execute(INSERT_ORDER, ['first', 1])
      await pause(150)
      await tx.execute(INSERT_ORDER, ['second', 2])
    })
    await pause(30)
    const waiting = Array.from({ length: 5 }, (_, index) => others.execute(INSERT_ORDER, [`waiting-${index}`, 3]))
    const queued = holder.transaction(tx => tx.execute(INSERT_ORDER, ['queued', 4]))

    await within(Promise.all([held, queued, ...waiting]), 'the writers behind the open transaction')
    const customers = storedCustomers(shop.path)
    expect(customers.slice(0, 2)).toEqual(['first', 'second'])
    expect([...customers].sort()).toEqual(
      ['first', 'second', 'queued', ...Array.from({ length: 5 }, (_, index) => `waiting-${index}`)].sort(),
    )
  })

  it('rolls back after the idle limit and after the total limit, with a separate error for each', async () => {
    const shop = await servedShop({
      customers: [],
      server: { interactiveTransactions: { idleTimeoutMs: 200, timeoutMs: 600 } },
    })
    const db = remote(shop)

    const idle = db.transaction(async tx => {
      await tx.execute(INSERT_ORDER, ['idle', 1])
      await pause(400)
      await tx.execute(INSERT_ORDER, ['after-idle', 2])
    })
    expect(await codeOf(idle)).toBe('TRANSACTION_IDLE_TIMEOUT')

    const long = db.transaction(async tx => {
      for (let step = 0; step < 12; step++) {
        await tx.execute(INSERT_ORDER, [`step-${step}`, step])
        await pause(100)
      }
    })
    expect(await codeOf(long)).toBe('TRANSACTION_TIMEOUT')
    expect(storedCustomers(shop.path)).toEqual([])

    await db.execute(INSERT_ORDER, ['afterwards', 3])
    expect(storedCustomers(shop.path)).toEqual(['afterwards'])
  })

  it('refuses limits that are not whole milliseconds', async () => {
    const shop = await servedShop()
    for (const limits of [{ idleTimeoutMs: 0 }, { timeoutMs: 1.5 }, { idleTimeoutMs: Number.NaN }, { timeoutMs: -1 }]) {
      expect(() => createServer(shop.sirannon, { acceptSql: true, interactiveTransactions: limits })).toThrow(
        expect.objectContaining({ code: 'INVALID_INTERACTIVE_TRANSACTIONS' }),
      )
    }
  })

  it('refuses the callback form over HTTP, which holds no socket open', async () => {
    const shop = await servedShop()
    expect(await codeOf(remote(shop, 'http').transaction(async () => 'never'))).toBe('TRANSPORT_ERROR')
  })
})

describe('interactive transactions on the wire', () => {
  it('rolls back the transaction of a socket that closes, and frees the writer for the next writer', async () => {
    const shop = await servedShop({ customers: [] })
    const socket = await rawSocket(shop)
    expect((await socket.request({ type: 'begin', id: 'b1' })).data).toEqual({ begun: true })
    const inserted = await socket.request({ type: 'statement', id: 's1', sql: INSERT_ORDER, params: ['orphan', 1] })
    expect(inserted.data).toMatchObject({ changes: 1 })
    socket.close()
    await socket.closed

    await within(remote(shop).execute(INSERT_ORDER, ['next', 2]), 'the write after the socket closed')
    expect(storedCustomers(shop.path)).toEqual(['next'])
  })

  it('holds one transaction per socket and refuses malformed transaction messages', async () => {
    const shop = await servedShop({ customers: [] })
    const socket = await rawSocket(shop)

    expect(
      (await socket.request({ type: 'statement', id: 'early', sql: INSERT_ORDER, params: ['x', 1] })).error?.code,
    ).toBe('NO_TRANSACTION')
    expect((await socket.request({ type: 'commit', id: 'early-commit' })).error?.code).toBe('NO_TRANSACTION')
    expect((await socket.request({ type: 'rollback', id: 'early-rollback' })).data).toEqual({ committed: false })

    expect((await socket.request({ type: 'begin', id: 'b1' })).data).toEqual({ begun: true })
    expect((await socket.request({ type: 'begin', id: 'b2' })).error?.code).toBe('TRANSACTION_ALREADY_OPEN')
    expect((await socket.request({ type: 'begin', id: 'b3', writeConcern: 'everyone' })).error?.code).toBe(
      'INVALID_MESSAGE',
    )
    expect((await socket.request({ type: 'statement', id: 's0' })).error?.code).toBe('INVALID_MESSAGE')
    expect((await socket.request({ type: 'statement', id: 's1', sql: 'SELECT 1', params: 7 })).error?.code).toBe(
      'INVALID_MESSAGE',
    )
    expect((await socket.request({ type: 'statement', id: 's2', sql: 'COMMIT' })).error?.code).toBe('FORBIDDEN_SQL')
    await socket.request({ type: 'statement', id: 's3', sql: INSERT_ORDER, params: ['kept', 1] })
    expect((await socket.request({ type: 'commit', id: 'c1' })).data).toEqual({ committed: true })
    expect(storedCustomers(shop.path)).toEqual(['kept'])
  })

  it('returns the rows of each statement in a statement list and a batch, over both transports', async () => {
    const shop = await servedShop({ customers: [] })
    for (const transport of ['websocket', 'http'] as const) {
      const db = remote(shop, transport)
      const listed = await db.transaction([
        { sql: `${INSERT_ORDER} RETURNING id, customer`, params: [`${transport}-a`, 1] },
        { sql: 'SELECT count(*) AS n FROM orders' },
        { sql: INSERT_ORDER, params: [`${transport}-b`, 2] },
      ])
      const stored = readSqlite<{ id: bigint }>(shop.path, 'SELECT id FROM orders WHERE customer = ?', [
        `${transport}-a`,
      ])
      expect(listed[0]?.rows).toEqual([{ id: Number(stored[0]?.id), customer: `${transport}-a` }])
      const [counted] = readSqlite<{ n: bigint }>(shop.path, 'SELECT count(*) AS n FROM orders WHERE id <= ?', [
        stored[0]?.id ?? 0n,
      ])
      expect(listed[1]?.rows).toEqual([{ n: Number(counted?.n) }])
      expect(listed[2]?.rows).toBeUndefined()
      expect(listed[2]?.changes).toBe(1)

      const batched = await db.batch(`${INSERT_ORDER} RETURNING customer`, [
        [`${transport}-c`, 3],
        [`${transport}-d`, 4],
      ])
      expect(batched.map(result => result.rows)).toEqual([
        [{ customer: `${transport}-c` }],
        [{ customer: `${transport}-d` }],
      ])
    }
    expect(storedCustomers(shop.path)).toHaveLength(8)
  })
})
