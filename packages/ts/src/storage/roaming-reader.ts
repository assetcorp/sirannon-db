import type { ColumnRead } from '../core/driver/column-reads.js'
import { bindPages, replicationPages } from '../core/driver/pages.js'
import type { Counted, SQLiteConnection, SQLiteStatement } from '../core/driver/types.js'
import { SirannonError } from '../core/errors.js'
import type { StorageThread, ThreadSet } from './worker-threads.js'

const LOST_THREAD_CODES: ReadonlySet<string> = new Set([
  'WRITER_WORKER_EXIT',
  'WRITER_WORKER_FATAL',
  'WRITER_WORKER_UNAVAILABLE',
])
const TRANSACTION_START = /^\s*(BEGIN|SAVEPOINT)\b/i
const TRANSACTION_END = /^\s*(COMMIT|END|ROLLBACK(?!\s+TO)|RELEASE)\b/i
const SETTING = /^\s*PRAGMA\b[^;]*;?\s*$/i

interface Placement {
  readonly thread: StorageThread
  readonly connection: Promise<SQLiteConnection>
  active: number
}

function losesThread(err: unknown): boolean {
  return err instanceof SirannonError && LOST_THREAD_CODES.has(err.code)
}

/**
 * One reader whose connection moves to an idle thread when a fetch for another database holds its thread. A transaction
 * keeps the reader on one thread until it ends.
 *
 * @internal
 */
export class RoamingReader {
  private current: Placement | null = null
  private readonly setup: ((conn: SQLiteConnection) => Promise<void>)[] = []
  private readonly closing = new Set<Promise<void>>()
  private transactionOpen = false
  private keepsThread = false
  private lostState: Error | null = null
  private closed = false
  readonly connection: SQLiteConnection

  private constructor(
    private readonly threads: ThreadSet,
    private readonly openOn: (thread: StorageThread) => Promise<SQLiteConnection>,
    private readonly isReplaced: (err: unknown) => boolean,
    limitsTime: boolean,
    countsRows: boolean,
  ) {
    this.connection = this.makeConnection(limitsTime, countsRows)
  }

  /**
   * Opens a reader on an idle thread.
   *
   * @param threads - The threads that readers share.
   * @param openOn - Opens a connection on a thread.
   * @param features - What the statements of the connection support.
   * @param isReplaced - Returns whether a failure comes from a replacement of the files, after which the reader opens
   * the new ones.
   * @returns The connection.
   */
  static async open(
    threads: ThreadSet,
    openOn: (thread: StorageThread) => Promise<SQLiteConnection>,
    features: { limitsTime: boolean; countsRows: boolean },
    isReplaced: (err: unknown) => boolean = () => false,
  ): Promise<SQLiteConnection> {
    const reader = new RoamingReader(threads, openOn, isReplaced, features.limitsTime, features.countsRows)
    await reader.request(async () => undefined)
    return reader.connection
  }

  private place(thread: StorageThread): Placement {
    thread.connections++
    thread.pending++
    const connection = this.openOn(thread)
      .then(async conn => {
        try {
          for (const apply of this.setup) await apply(conn)
        } catch (err) {
          await conn.close().catch(() => undefined)
          throw err
        }
        return conn
      })
      .catch(err => {
        thread.connections--
        throw err
      })
      .finally(() => {
        thread.pending--
      })
    connection.catch(() => undefined)
    return { thread, connection, active: 0 }
  }

  private choose(): Placement {
    const { current } = this
    if (current !== null) {
      if (this.transactionOpen || this.keepsThread || current.active > 0 || current.thread.pending === 0) return current
      const idle = this.threads.idle()
      if (idle === null) return current
      this.current = this.place(idle)
      this.retire(current)
      return this.current
    }
    this.current = this.place(this.threads.pick())
    return this.current
  }

  private retire(placement: Placement): void {
    const closing = placement.connection
      .then(
        conn =>
          conn.close().finally(() => {
            placement.thread.connections--
          }),
        () => undefined,
      )
      .catch(() => undefined)
      .finally(() => this.closing.delete(closing))
    this.closing.add(closing)
  }

  private drop(placement: Placement, err: unknown): void {
    if (this.current !== placement) return
    this.current = null
    this.retire(placement)
    if (!this.transactionOpen && !this.keepsThread) return
    const reason = this.isReplaced(err)
      ? 'Another process replaces the files of the database before this read transaction ends, so start it again'
      : `The thread of this read transaction stops before the transaction ends: ${err instanceof Error ? err.message : String(err)}`
    this.lostState = new SirannonError(reason, 'TRANSACTION_ERROR')
  }

  private async request<T>(operation: (conn: SQLiteConnection) => Promise<T>, tries = 2): Promise<T> {
    for (let attempt = 1; ; attempt++) {
      if (this.closed) throw new SirannonError('The reader connection is closed', 'CONNECTION_POOL_ERROR')
      if (this.lostState !== null) throw this.lostState
      const placement = this.choose()
      const { thread } = placement
      placement.active++
      thread.pending++
      try {
        const conn = await placement.connection.catch(err => {
          if (this.current === placement) this.current = null
          throw err
        })
        return await operation(conn)
      } catch (err) {
        const isReplaced = this.isReplaced(err)
        if (!losesThread(err) && !isReplaced) throw err
        this.drop(placement, err)
        if (isReplaced && this.lostState !== null) throw this.lostState
        if (attempt === tries || this.lostState !== null) throw err
      } finally {
        placement.active--
        thread.pending--
      }
    }
  }

  private async exec(sql: string): Promise<void> {
    if (TRANSACTION_END.test(sql)) {
      try {
        await this.request(conn => conn.exec(sql))
      } finally {
        this.transactionOpen = false
        if (!this.keepsThread) this.lostState = null
      }
      return
    }
    if (TRANSACTION_START.test(sql)) {
      this.choose()
      this.transactionOpen = true
      try {
        await this.request(conn => conn.exec(sql))
      } catch (err) {
        this.transactionOpen = false
        this.lostState = null
        throw err
      }
      return
    }
    if (SETTING.test(sql)) {
      const apply = (conn: SQLiteConnection) => conn.exec(sql)
      await this.request(apply)
      this.setup.push(apply)
      return
    }
    this.choose()
    this.keepsThread = true
    await this.request(conn => conn.exec(sql))
  }

  private statement(sql: string, limitsTime: boolean, countsRows: boolean, timeLimitMs?: number): SQLiteStatement {
    const call = <T>(use: (statement: SQLiteStatement) => Promise<T> | undefined) =>
      this.request(async conn => {
        const plain = await conn.prepare(sql)
        const statement = timeLimitMs === undefined ? plain : plain.withTimeLimit?.(timeLimitMs)
        const result = statement && use(statement)
        if (result === undefined) {
          throw new SirannonError('The reader statement lacks a call that its driver reports', 'INVALID_DRIVER')
        }
        return result
      })
    const statement: SQLiteStatement = {
      all: <T>(...params: unknown[]) => call<T[]>(stmt => stmt.all<T>(...params)),
      get: <T>(...params: unknown[]) => call<T | undefined>(stmt => stmt.get<T>(...params)),
      run: (...params) => call(stmt => stmt.run(...params)),
      allRaw: <T>(...params: unknown[]) => call<T[]>(stmt => stmt.allRaw?.<T>(...params)),
      allWithColumns: (limits, ...params) => call<ColumnRead>(stmt => stmt.allWithColumns?.(limits, ...params)),
    }
    if (countsRows) {
      statement.allCounted = <T>(...params: unknown[]) => call<Counted<T[]>>(stmt => stmt.allCounted?.<T>(...params))
      statement.getCounted = <T>(...params: unknown[]) =>
        call<Counted<T | undefined>>(stmt => stmt.getCounted?.<T>(...params))
      statement.allRawCounted = <T>(...params: unknown[]) =>
        call<Counted<T[]>>(stmt => stmt.allRawCounted?.<T>(...params))
    }
    if (limitsTime && timeLimitMs === undefined) {
      statement.withTimeLimit = limit => this.statement(sql, limitsTime, countsRows, limit)
    }
    return statement
  }

  private makeConnection(limitsTime: boolean, countsRows: boolean): SQLiteConnection {
    const connection: SQLiteConnection = {
      exec: sql => this.exec(sql),
      prepare: async sql => this.statement(sql, limitsTime, countsRows),
      transaction: fn => this.request(conn => conn.transaction(fn), 1),
      close: () => this.close(),
      loadExtension: async extensionPath => {
        const apply = async (conn: SQLiteConnection) => conn.loadExtension?.(extensionPath)
        await this.request(apply)
        this.setup.push(apply)
      },
      copyRunsOffCallerThread: true,
      copyDatabase: copy =>
        this.request(async conn => {
          if (!conn.copyDatabase) throw new SirannonError('The driver has no stepped copy call', 'BACKUP_UNSUPPORTED')
          return conn.copyDatabase(copy)
        }),
    }
    bindPages(connection, (operation, onStep) => this.request(conn => replicationPages(conn, operation, onStep)))
    return connection
  }

  private async close(): Promise<void> {
    if (!this.closed) {
      this.closed = true
      if (this.current !== null) this.retire(this.current)
      this.current = null
    }
    while (this.closing.size > 0) await Promise.all(this.closing)
  }
}
