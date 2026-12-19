import type { SQLiteConnection } from './driver/types.js'
import { ExecutionTimeoutError, SirannonError, TransactionError } from './errors.js'
import { isExecutionTimeout } from './execution-deadline.js'

const rolledBack = new WeakSet<object>()

const ROLLED_BACK_BY_SQLITE_MESSAGE =
  'SQLite rolled this transaction back when one of its statements failed, so the transaction executes no further statements and commits nothing'

const ROLLING_BACK_MESSAGE =
  'This transaction failed and is rolling back, so it executes no further statements; execute them in a new transaction'

interface OpenTransaction {
  tail: Promise<void>
  inFlight: number
  endedBySqlite: SirannonError | null
  rollingBack: boolean
}

const openTransactions = new WeakMap<SQLiteConnection, OpenTransaction>()

function refusalOf(open: OpenTransaction): SirannonError | null {
  if (open.endedBySqlite) return open.endedBySqlite
  return open.rollingBack ? new SirannonError(ROLLING_BACK_MESSAGE, 'TRANSACTION_CLOSED') : null
}

function rolledBackBySqlite(cause: unknown): SirannonError {
  return isExecutionTimeout(cause)
    ? new ExecutionTimeoutError(ROLLED_BACK_BY_SQLITE_MESSAGE)
    : new TransactionError(ROLLED_BACK_BY_SQLITE_MESSAGE, cause)
}

async function noteFailure(conn: SQLiteConnection, open: OpenTransaction, cause: unknown): Promise<void> {
  if (open.endedBySqlite !== null) return
  try {
    await conn.exec('BEGIN')
  } catch {
    return
  }
  open.endedBySqlite = rolledBackBySqlite(cause)
}

/**
 * Refuses a statement on a connection whose transaction SQLite already rolled back, such as after an interrupt or an
 * `OR ROLLBACK` conflict, so that the statement never commits on its own outside the transaction.
 *
 * @param conn - The connection that holds the transaction.
 * @throws A `TransactionError`, or an `ExecutionTimeoutError` when a time limit ended the transaction.
 * @internal
 */
export function refuseEndedTransaction(conn: SQLiteConnection): void {
  const open = openTransactions.get(conn)
  const refusal = open === undefined ? null : refusalOf(open)
  if (refusal) throw refusal
}

/**
 * Executes one statement of the transaction that `conn` holds, after every earlier statement of that transaction has
 * settled, and records when a failure made SQLite roll the transaction back, so that every later statement and the
 * commit fail.
 *
 * @param conn - The connection that holds the transaction, or any connection outside one.
 * @param statement - The call that executes the statement on `conn`.
 * @returns What `statement` returns.
 * @internal
 */
export function runTransactionStatement<T>(conn: SQLiteConnection, statement: () => Promise<T>): Promise<T> {
  const open = openTransactions.get(conn)
  if (open === undefined) return statement()
  const run = async () => {
    const refusal = refusalOf(open)
    if (refusal) throw refusal
    try {
      return await statement()
    } catch (error) {
      await noteFailure(conn, open, error)
      throw error
    }
  }
  const result = open.inFlight === 0 ? run() : open.tail.then(run)
  open.inFlight++
  const settled = () => {
    open.inFlight--
  }
  open.tail = result.then(settled, settled)
  return result
}

/**
 * Rolls back a failed transaction and records when SQLite confirms the rollback.
 * @param conn - The connection holding the transaction.
 * @param error - The error from the statement or commit.
 * @internal
 */
export async function rollbackAfterError(conn: SQLiteConnection, error: unknown): Promise<void> {
  try {
    await conn.exec('ROLLBACK')
    if (error instanceof Error) rolledBack.add(error)
  } catch {}
}

/**
 * Returns whether the driver confirmed a rollback after the refused commit.
 * @param error - The error from the transaction.
 * @returns Whether another transaction can safely retry its writes.
 * @internal
 */
export function confirmedRollback(error: unknown): boolean {
  return (
    error instanceof Error && (rolledBack.has(error) || (error.cause instanceof Error && rolledBack.has(error.cause)))
  )
}

/**
 * Returns the error that Sirannon raises when SQLite refuses to commit a transaction, with the error that SQLite raised as the cause.
 *
 * @param err - The error that the failed `COMMIT` raised.
 * @returns A `TransactionError`, or `err` itself when it is already a `SirannonError`.
 * @internal
 */
export function commitFailure(err: unknown): SirannonError {
  if (err instanceof SirannonError) return err
  const reason = err instanceof Error ? err.message : String(err)
  return new TransactionError(`SQLite could not commit the transaction: ${reason}`, err)
}

/**
 * Executes `body` inside one transaction on `conn` and returns its result, raising `TRANSACTION_ERROR` when the body succeeds but SQLite refuses the commit.
 *
 * @param conn - The writer connection that owns the transaction.
 * @param body - The work to execute inside the transaction.
 * @returns What `body` returns.
 * @internal
 */
export async function runWriterTransaction<T>(
  conn: SQLiteConnection,
  body: (txConn: SQLiteConnection) => Promise<T>,
): Promise<T> {
  let bodyFinished = false
  try {
    return await conn.transaction(async txConn => {
      const open: OpenTransaction = { tail: Promise.resolve(), inFlight: 0, endedBySqlite: null, rollingBack: false }
      openTransactions.set(txConn, open)
      openTransactions.set(conn, open)
      try {
        const value = await body(txConn)
        bodyFinished = true
        await open.tail
        if (open.endedBySqlite) throw open.endedBySqlite
        return value
      } catch (error: unknown) {
        if (!bodyFinished) {
          open.rollingBack = true
          await open.tail
        }
        throw error
      } finally {
        openTransactions.delete(txConn)
        openTransactions.delete(conn)
      }
    })
  } catch (err: unknown) {
    if (!bodyFinished) throw err
    throw commitFailure(err)
  }
}

/**
 * A function that executes some work inside one transaction on a writer connection and returns what that work returns.
 *
 * @internal
 */
export type WriterTransactionRunner = <T>(
  conn: SQLiteConnection,
  body: (txConn: SQLiteConnection) => Promise<T>,
) => Promise<T>

const JOINED_TRANSACTION_SAVEPOINT = 'sirannon_joined'

function execInTurn(conn: SQLiteConnection, sql: string): Promise<void> {
  return runTransactionStatement(conn, () => conn.exec(sql))
}

async function unwindSavepoint(conn: SQLiteConnection): Promise<void> {
  try {
    await execInTurn(conn, `ROLLBACK TO ${JOINED_TRANSACTION_SAVEPOINT}`)
    await execInTurn(conn, `RELEASE ${JOINED_TRANSACTION_SAVEPOINT}`)
  } catch {}
}

/**
 * Executes `body` inside a savepoint on `conn` and returns its result, so that
 * its writes join the transaction that the caller already holds on the writer,
 * and only those writes roll back when `body` throws.
 *
 * Where no transaction is open, the savepoint opens one and its release
 * commits it, and a release that SQLite refuses raises `TRANSACTION_ERROR`.
 *
 * @param conn - The writer connection that the caller holds.
 * @param body - The work to execute inside the savepoint.
 * @returns What `body` returns.
 * @internal
 */
export async function runInSavepoint<T>(
  conn: SQLiteConnection,
  body: (txConn: SQLiteConnection) => Promise<T>,
): Promise<T> {
  refuseEndedTransaction(conn)
  await execInTurn(conn, `SAVEPOINT ${JOINED_TRANSACTION_SAVEPOINT}`)
  let value: T
  try {
    value = await body(conn)
  } catch (err: unknown) {
    const open = openTransactions.get(conn)
    if (open) await runTransactionStatement(conn, () => noteFailure(conn, open, err)).catch(() => {})
    await unwindSavepoint(conn)
    throw err
  }
  refuseEndedTransaction(conn)
  try {
    await execInTurn(conn, `RELEASE ${JOINED_TRANSACTION_SAVEPOINT}`)
  } catch (err: unknown) {
    await unwindSavepoint(conn)
    throw commitFailure(err)
  }
  return value
}
