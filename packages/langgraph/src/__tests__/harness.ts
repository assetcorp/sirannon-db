import { mkdtempSync, rmSync } from 'node:fs'
import net from 'node:net'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { Sirannon } from '@delali/sirannon-db'
import { SirannonClient } from '@delali/sirannon-db/client'
import { betterSqlite3 } from '@delali/sirannon-db/driver/better-sqlite3'
import { createServer, type SirannonServer } from '@delali/sirannon-db/server'
import BetterSqlite3 from 'better-sqlite3'
import type { SirannonDatabase } from '../index.js'

const DATABASE_ID = 'graphs'
const LOOPBACK = '127.0.0.1'
const LISTEN_ATTEMPTS = 5

export type DeploymentKind = 'embedded' | 'websocket' | 'http'

export interface Deployment {
  readonly kind: DeploymentKind
  readonly path: string
  open(): Promise<SirannonDatabase>
  restart(): Promise<SirannonDatabase>
  stop(): Promise<void>
}

const cleanups: Array<() => Promise<void> | void> = []

export async function releaseDeployments(): Promise<void> {
  for (const cleanup of cleanups.splice(0).reverse()) await cleanup()
}

function scratchDirectory(): string {
  const dir = mkdtempSync(join(tmpdir(), 'sirannon-langgraph-'))
  cleanups.push(() => rmSync(dir, { recursive: true, force: true }))
  return dir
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

async function listen(sirannon: Sirannon, acceptSql: boolean): Promise<SirannonServer> {
  let lastError: unknown = new Error('The server never listened')
  for (let attempt = 0; attempt < LISTEN_ATTEMPTS; attempt++) {
    const server = createServer(sirannon, { host: LOOPBACK, port: await unusedPort(), acceptSql })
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

export function deployment(kind: DeploymentKind, options: { acceptSql?: boolean } = {}): Deployment {
  const path = join(scratchDirectory(), 'graphs.db')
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

  async function open(): Promise<SirannonDatabase> {
    sirannon = new Sirannon({ driver: betterSqlite3() })
    const database = await sirannon.open(DATABASE_ID, path)
    if (kind === 'embedded') return database
    server = await listen(sirannon, options.acceptSql ?? true)
    client = new SirannonClient(`http://${LOOPBACK}:${server.listeningPort}`, { transport: kind })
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
  }
}

export function readRaw<T>(path: string, sql: string, params: unknown[] = []): T[] {
  const reader = new BetterSqlite3(path, { readonly: true, fileMustExist: true })
  try {
    return reader.prepare(sql).all(...params) as T[]
  } finally {
    reader.close()
  }
}

export function writeRaw(path: string, sql: string, params: unknown[] = []): void {
  const writer = new BetterSqlite3(path, { fileMustExist: true, timeout: 5_000 })
  try {
    writer.prepare(sql).run(...params)
  } finally {
    writer.close()
  }
}
