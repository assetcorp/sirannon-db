import { mkdtempSync, rmSync } from 'node:fs'
import net from 'node:net'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { DatabaseSync, type SQLInputValue } from 'node:sqlite'
import { type Database, type DatabaseOptions, Sirannon } from '@delali/sirannon-db'
import { type RemoteDatabase, SirannonClient } from '@delali/sirannon-db/client'
import { betterSqlite3 } from '@delali/sirannon-db/driver/better-sqlite3'
import { nodeSqlite } from '@delali/sirannon-db/driver/node'
import { createServer, type SirannonServer } from '@delali/sirannon-db/server'
import BetterSqlite3 from 'better-sqlite3'

const DATABASE_ID = 'agents'
const LOOPBACK = '127.0.0.1'
const LISTEN_ATTEMPTS = 5

export type DriverName = 'better-sqlite3' | 'node'
export type DeploymentKind = DriverName | 'websocket'
export type StoreDatabase = Database | RemoteDatabase

export interface Deployment {
  readonly kind: DeploymentKind
  readonly path: string
  open(options?: DatabaseOptions): Promise<StoreDatabase>
  restart(): Promise<StoreDatabase>
  stop(): Promise<void>
  registry(): Sirannon
  readRaw<T>(sql: string, params?: unknown[]): T[]
  writeRaw(sql: string): void
}

const cleanups: Array<() => Promise<void> | void> = []

export async function releaseNodes(): Promise<void> {
  for (const cleanup of cleanups.splice(0).reverse()) await cleanup()
}

function driverOf(kind: DeploymentKind): DriverName {
  return kind === 'node' ? 'node' : 'better-sqlite3'
}

function newRegistry(driver: DriverName): Sirannon {
  return new Sirannon({ driver: driver === 'node' ? nodeSqlite() : betterSqlite3() })
}

function readWithBetterSqlite3<T>(path: string, sql: string, params: unknown[]): T[] {
  const reader = new BetterSqlite3(path, { readonly: true, fileMustExist: true })
  try {
    return reader.prepare(sql).all(...params) as T[]
  } finally {
    reader.close()
  }
}

function readWithNodeSqlite<T>(path: string, sql: string, params: unknown[]): T[] {
  const reader = new DatabaseSync(path, { readOnly: true })
  try {
    return reader.prepare(sql).all(...(params as SQLInputValue[])) as T[]
  } finally {
    reader.close()
  }
}

function writeWithBetterSqlite3(path: string, sql: string): void {
  const writer = new BetterSqlite3(path, { fileMustExist: true, timeout: 5_000 })
  try {
    writer.exec(sql)
  } finally {
    writer.close()
  }
}

function writeWithNodeSqlite(path: string, sql: string): void {
  const writer = new DatabaseSync(path)
  try {
    writer.exec('PRAGMA busy_timeout = 5000')
    writer.exec(sql)
  } finally {
    writer.close()
  }
}

function unusedPort(): Promise<number> {
  return new Promise((resolve, reject) => {
    const probe = net.createServer()
    probe.once('error', reject)
    probe.listen(0, LOOPBACK, () => {
      const address = probe.address()
      probe.close(err => {
        if (err) reject(err)
        else if (typeof address === 'object' && address !== null) resolve(address.port)
        else reject(new Error('The port probe reported no port'))
      })
    })
  })
}

async function listen(sirannon: Sirannon): Promise<SirannonServer> {
  let lastError: unknown = new Error('The server never listened')
  for (let attempt = 0; attempt < LISTEN_ATTEMPTS; attempt++) {
    const server = createServer(sirannon, { host: LOOPBACK, port: await unusedPort(), acceptSql: true })
    try {
      await server.listen()
      return server
    } catch (err) {
      lastError = err
      await server.close().catch(() => {})
    }
  }
  throw lastError
}

export function deployment(kind: DeploymentKind): Deployment {
  const driver = driverOf(kind)
  const dir = mkdtempSync(join(tmpdir(), 'sirannon-mastra-'))
  cleanups.push(() => rmSync(dir, { recursive: true, force: true }))
  const path = join(dir, 'agents.db')
  let sirannon: Sirannon | undefined
  let server: SirannonServer | undefined
  let client: SirannonClient | undefined

  async function stop(): Promise<void> {
    client?.close()
    client = undefined
    await server?.close()
    server = undefined
    await sirannon?.shutdown()
    sirannon = undefined
  }

  async function open(options?: DatabaseOptions): Promise<StoreDatabase> {
    sirannon = newRegistry(driver)
    const database = await sirannon.open(DATABASE_ID, path, options)
    if (kind !== 'websocket') return database
    server = await listen(sirannon)
    client = new SirannonClient(`http://${LOOPBACK}:${server.listeningPort}`, { transport: 'websocket' })
    return client.database(DATABASE_ID)
  }

  cleanups.push(stop)
  return {
    kind,
    path,
    open,
    stop,
    restart: async () => {
      await stop()
      return open()
    },
    registry: () => {
      const extra = newRegistry(driver)
      cleanups.push(() => extra.shutdown())
      return extra
    },
    readRaw: <T>(sql: string, params: unknown[] = []) =>
      driver === 'node' ? readWithNodeSqlite<T>(path, sql, params) : readWithBetterSqlite3<T>(path, sql, params),
    writeRaw: (sql: string) => (driver === 'node' ? writeWithNodeSqlite(path, sql) : writeWithBetterSqlite3(path, sql)),
  }
}
