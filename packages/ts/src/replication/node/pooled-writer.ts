import { AsyncLocalStorage } from 'node:async_hooks'
import type { Database } from '../../core/database.js'
import type { SQLiteConnection, SQLiteStatement } from '../../core/driver/types.js'
import { WriterLock } from '../../core/writer-lock.js'
import { runInSavepoint } from '../../core/writer-transaction.js'

type WithConnection = <T>(work: (conn: SQLiteConnection) => Promise<T>) => Promise<T>

export function pooledWriter(db: Database): SQLiteConnection {
  return leasedWriter(work => db.withReplicationWriter(work))
}

export function privateWriter(conn: SQLiteConnection): SQLiteConnection {
  const lock = new WriterLock()
  return leasedWriter(
    work => lock.runWithoutChangeSignal(() => work(conn)),
    () => conn.close(),
  )
}

function leasedWriter(withConnection: WithConnection, close: () => Promise<void> = async () => {}): SQLiteConnection {
  const context = new AsyncLocalStorage<{ conn: SQLiteConnection; active: boolean }>()
  function borrow<T>(op: (conn: SQLiteConnection) => Promise<T>): Promise<T> {
    const held = context.getStore()
    return held?.active ? op(held.conn) : withConnection(op)
  }
  return {
    exec: sql => borrow(conn => conn.exec(sql)),
    prepare: async sql => {
      const cache = new WeakMap<SQLiteConnection, Promise<SQLiteStatement>>()
      function use<T>(op: (statement: SQLiteStatement) => Promise<T>): Promise<T> {
        return borrow(async conn => {
          let prepared = cache.get(conn)
          if (!prepared) {
            prepared = conn.prepare(sql).catch(error => {
              cache.delete(conn)
              throw error
            })
            cache.set(conn, prepared)
          }
          return op(await prepared)
        })
      }
      return {
        all: <T>(...params: unknown[]) => use(stmt => stmt.all<T>(...params)),
        get: <T>(...params: unknown[]) => use(stmt => stmt.get<T>(...params)),
        run: (...params) => use(stmt => stmt.run(...params)),
      }
    },
    transaction: fn => {
      const held = context.getStore()
      if (held?.active) return runInSavepoint(held.conn, fn)
      return borrow(conn =>
        conn.transaction(tx => {
          const scope = { conn: tx, active: true }
          return context.run(scope, async () => {
            try {
              return await fn(tx)
            } finally {
              scope.active = false
            }
          })
        }),
      )
    },
    close,
  }
}
