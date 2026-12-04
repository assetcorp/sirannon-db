import { AsyncLocalStorage } from 'node:async_hooks'
import type { Database } from '../../core/database.js'
import type { SQLiteConnection, SQLiteStatement } from '../../core/driver/types.js'
import { WriterLock } from '../../core/writer-lock.js'
import { runInSavepoint, runWriterTransaction } from '../../core/writer-transaction.js'
import { ReplicationGroupCommitter } from './group-commit.js'

type WithConnection = <T>(work: (conn: SQLiteConnection) => Promise<T>) => Promise<T>
type Admission = <T>(work: (lease: WithConnection) => Promise<T>) => Promise<T>
const groups = new WeakMap<
  SQLiteConnection,
  <T>(size: number, work: (tx: SQLiteConnection) => Promise<T>) => Promise<T>
>()

/**
 * Commits a caller's statements with the other writes waiting for this writer.
 * @param conn - The replication writer.
 * @param size - The number of statements from this caller.
 * @param work - The statements and their replication bookkeeping.
 * @returns The value of the committed write.
 * @internal
 */
export function commitReplicatedWrite<T>(
  conn: SQLiteConnection,
  size: number,
  work: (tx: SQLiteConnection) => Promise<T>,
): Promise<T> {
  const submit = groups.get(conn)
  return submit ? submit(size, work) : runWriterTransaction(conn, work)
}

export function pooledWriter(db: Database): SQLiteConnection {
  return leasedWriter(work => db.admitReplicationWrite(work))
}

export function privateWriter(conn: SQLiteConnection): SQLiteConnection {
  const lock = new WriterLock()
  return leasedWriter(
    work => work(op => lock.runWithoutChangeSignal(() => op(conn))),
    () => conn.close(),
  )
}

function leasedWriter(admit: Admission, close: () => Promise<void> = async () => {}): SQLiteConnection {
  const context = new AsyncLocalStorage<{ conn: SQLiteConnection; active: boolean }>()
  async function scoped<T>(conn: SQLiteConnection, fn: (conn: SQLiteConnection) => Promise<T>): Promise<T> {
    const scope = { conn, active: true }
    try {
      return await context.run(scope, fn, conn)
    } finally {
      scope.active = false
    }
  }
  let group: ReplicationGroupCommitter | undefined
  function borrow<T>(op: (conn: SQLiteConnection) => Promise<T>): Promise<T> {
    const held = context.getStore()
    return held?.active ? op(held.conn) : admit(lease => lease(op))
  }
  const writer: SQLiteConnection = {
    exec: sql => borrow(conn => conn.exec(sql)),
    prepare: async sql => {
      const cache = new WeakMap<SQLiteConnection, Promise<SQLiteStatement>>()
      function use<T>(op: (statement: SQLiteStatement) => Promise<T>): Promise<T> {
        return borrow(async conn => {
          let prepared = cache.get(conn)
          if (!prepared) {
            prepared = conn.prepare(sql)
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
      group?.seal()
      return borrow(conn => conn.transaction(tx => scoped(tx, fn)))
    },
    close,
  }
  groups.set(writer, (size, work) =>
    admit(lease => {
      group ??= new ReplicationGroupCommitter(run =>
        lease(conn => run(fn => runWriterTransaction(conn, tx => scoped(tx, fn)))),
      )
      return group.submit(size, work)
    }),
  )
  return writer
}
