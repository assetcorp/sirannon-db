import { AsyncLocalStorage } from 'node:async_hooks'
import type { Database } from '../../core/database.js'
import type { SQLiteConnection, SQLiteStatement } from '../../core/driver/types.js'
import { WriterLock } from '../../core/writer-lock.js'
import { runInSavepoint, runWriterTransaction } from '../../core/writer-transaction.js'
import { ReplicationGroupCommitter } from './group-commit.js'

type WithConnection = <T>(work: (conn: SQLiteConnection) => Promise<T>) => Promise<T>
type Admission = <T>(work: (lease: WithConnection) => Promise<T>) => Promise<T>
type TransactionHook = <T>(conn: SQLiteConnection, transaction: WithTransaction<T>) => Promise<T>
type TransactionStep = (tx: SQLiteConnection) => Promise<void>
type WithTransaction<T> = (beforeCommit: TransactionStep, beforeStatements: TransactionStep) => Promise<T>
export const commitHooks = new WeakMap<SQLiteConnection, TransactionHook>()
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

const leases = new WeakMap<SQLiteConnection, WithConnection>()

/**
 * Holds the replication writer across the operation, including transactions that it opens.
 * @param writer - The replication writer.
 * @param work - The operation to execute on the leased connection.
 * @returns The result of the operation.
 * @internal
 */
export function withReplicationLease<T>(
  writer: SQLiteConnection,
  work: (conn: SQLiteConnection) => Promise<T>,
): Promise<T> {
  const lease = leases.get(writer)
  return lease ? lease(work) : work(writer)
}

export function pooledWriter(db: Database): SQLiteConnection {
  return leasedWriter(
    work => db.admitReplicationWrite(work),
    work => db.withReplicationWriter(work),
  )
}

export function privateWriter(conn: SQLiteConnection): SQLiteConnection {
  const lock = new WriterLock()
  const lease: WithConnection = work => lock.runWithoutChangeSignal(() => work(conn))
  return leasedWriter(
    work => work(lease),
    lease,
    () => conn.close(),
  )
}

function leasedWriter(
  admit: Admission,
  lease: WithConnection,
  close: () => Promise<void> = async () => {},
): SQLiteConnection {
  const context = new AsyncLocalStorage<{ conn: SQLiteConnection; active: boolean; transaction: boolean }>()
  async function scoped<T>(
    conn: SQLiteConnection,
    transaction: boolean,
    fn: (conn: SQLiteConnection) => Promise<T>,
  ): Promise<T> {
    const scope = { conn, active: true, transaction }
    try {
      return await context.run(scope, fn, conn)
    } finally {
      scope.active = false
    }
  }
  let group: ReplicationGroupCommitter | undefined
  function commit<T>(conn: SQLiteConnection, work: (tx: SQLiteConnection) => Promise<T>, grouped = false) {
    const hook = commitHooks.get(writer)
    const transaction = (finish?: TransactionStep, begin?: TransactionStep) => {
      const run = async (tx: SQLiteConnection) => {
        if (begin) await begin(tx)
        const result = await scoped(tx, true, work)
        if (finish) await finish(tx)
        return result
      }
      return grouped ? runWriterTransaction(conn, run) : conn.transaction(run)
    }
    return hook ? hook<T>(conn, transaction) : transaction()
  }
  function borrow<T>(op: (conn: SQLiteConnection) => Promise<T>): Promise<T> {
    const held = context.getStore()
    return held?.active ? op(held.conn) : lease(op)
  }
  const writer: SQLiteConnection = {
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
      if (held?.active && held.transaction) return runInSavepoint(held.conn, fn)
      group?.seal()
      const run = (conn: SQLiteConnection) => commit(conn, fn)
      return held?.active ? run(held.conn) : admit(lock => lock(run))
    },
    close,
  }
  leases.set(writer, work => admit(lock => lock(conn => scoped(conn, false, work))))
  groups.set(writer, (size, work) =>
    admit(lease => {
      group ??= new ReplicationGroupCommitter(run => lease(conn => run(fn => commit(conn, fn, true))))
      return group.submit(size, work)
    }),
  )
  return writer
}
