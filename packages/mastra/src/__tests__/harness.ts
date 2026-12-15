import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { DatabaseSync, type SQLInputValue } from 'node:sqlite'
import { type Database, type DatabaseOptions, Sirannon } from '@delali/sirannon-db'
import { betterSqlite3 } from '@delali/sirannon-db/driver/better-sqlite3'
import { nodeSqlite } from '@delali/sirannon-db/driver/node'
import BetterSqlite3 from 'better-sqlite3'

const DATABASE_ID = 'agents'

export type DriverName = 'better-sqlite3' | 'node'

export interface EmbeddedNode {
  readonly path: string
  open(options?: DatabaseOptions): Promise<Database>
  restart(): Promise<Database>
  stop(): Promise<void>
  registry(): Sirannon
  readRaw<T>(sql: string, params?: unknown[]): T[]
  writeRaw(sql: string): void
}

const cleanups: Array<() => Promise<void> | void> = []

export async function releaseNodes(): Promise<void> {
  for (const cleanup of cleanups.splice(0).reverse()) await cleanup()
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

export function embeddedNode(driver: DriverName): EmbeddedNode {
  const dir = mkdtempSync(join(tmpdir(), 'sirannon-mastra-'))
  cleanups.push(() => rmSync(dir, { recursive: true, force: true }))
  const path = join(dir, 'agents.db')
  let sirannon: Sirannon | undefined

  async function stop(): Promise<void> {
    await sirannon?.shutdown()
    sirannon = undefined
  }

  async function open(options?: DatabaseOptions): Promise<Database> {
    sirannon = newRegistry(driver)
    return sirannon.open(DATABASE_ID, path, options)
  }

  cleanups.push(stop)
  return {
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
