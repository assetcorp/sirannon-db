import { SirannonError } from '../core/errors.js'
import type { Transaction } from '../core/transaction.js'
import type { InteractiveTransactionLimits, Params, QueryOptions, ServerExecutionTarget } from '../core/types.js'
import { InteractiveSession, savepointCommand } from './interactive-session.js'
import type { StatementResponse } from './protocol.js'
import { runStatement } from './statement-rows.js'

const DEFAULT_IDLE_TIMEOUT_MS = 5_000
const DEFAULT_TIMEOUT_MS = 15_000
const MAX_TIMER_MS = 2_147_483_647

/**
 * The two deadlines of every interactive transaction on a server, with each default filled in.
 *
 * @internal
 */
export interface ResolvedTransactionLimits {
  readonly idleTimeoutMs: number
  readonly timeoutMs: number
}

function limitOf(value: unknown, fallback: number, name: string): number {
  if (value === undefined) return fallback
  if (typeof value !== 'number' || !Number.isInteger(value) || value < 1 || value > MAX_TIMER_MS) {
    throw new SirannonError(
      `interactiveTransactions.${name} must be a whole number of milliseconds from 1 to ${MAX_TIMER_MS}`,
      'INVALID_INTERACTIVE_TRANSACTIONS',
    )
  }
  return value
}

/**
 * Returns the deadlines of interactive transactions from the server's options, with the defaults for the ones that
 * the options leave out.
 *
 * @param limits - The `interactiveTransactions` option of the server.
 * @returns The idle limit and the total limit, in milliseconds.
 * @throws A `SirannonError` with code `INVALID_INTERACTIVE_TRANSACTIONS` when a limit is not a whole number from 1 to
 * 2147483647.
 * @internal
 */
export function resolveTransactionLimits(limits: InteractiveTransactionLimits | undefined): ResolvedTransactionLimits {
  return {
    idleTimeoutMs: limitOf(limits?.idleTimeoutMs, DEFAULT_IDLE_TIMEOUT_MS, 'idleTimeoutMs'),
    timeoutMs: limitOf(limits?.timeoutMs, DEFAULT_TIMEOUT_MS, 'timeoutMs'),
  }
}

function noTransaction(): SirannonError {
  return new SirannonError('This socket holds no open transaction; send a begin message first', 'NO_TRANSACTION')
}

function alreadyOpen(): SirannonError {
  return new SirannonError(
    'This socket already holds an open transaction; commit it or roll it back before you begin another',
    'TRANSACTION_ALREADY_OPEN',
  )
}

function idleExpired(limitMs: number): SirannonError {
  return new SirannonError(
    `The server rolled the transaction back because no statement arrived for ${limitMs} ms`,
    'TRANSACTION_IDLE_TIMEOUT',
  )
}

function totalExpired(limitMs: number): SirannonError {
  return new SirannonError(
    `The server rolled the transaction back because it stayed open for ${limitMs} ms`,
    'TRANSACTION_TIMEOUT',
  )
}

class OpenTransaction {
  endedBy: SirannonError | undefined
  private finished = false
  private running = 0
  private idleTimer: ReturnType<typeof setTimeout> | undefined
  private readonly totalTimer: ReturnType<typeof setTimeout>

  private constructor(
    private readonly session: InteractiveSession,
    private readonly limits: ResolvedTransactionLimits,
  ) {
    this.totalTimer = setTimeout(() => this.expire(totalExpired(limits.timeoutMs)), limits.timeoutMs)
    this.armIdle()
  }

  static async start(
    target: ServerExecutionTarget,
    limits: ResolvedTransactionLimits,
    options: QueryOptions | undefined,
  ): Promise<OpenTransaction> {
    return new OpenTransaction(await InteractiveSession.open(target, options, noTransaction), limits)
  }

  run(sql: string, params: Params | undefined): Promise<StatementResponse> {
    if (this.endedBy) return Promise.reject(this.endedBy)
    if (this.finished) return Promise.reject(noTransaction())
    this.disarmIdle()
    this.running++
    const savepoint = savepointCommand(sql)
    const result =
      savepoint === undefined
        ? this.session.run(tx => this.statement(tx, sql, params))
        : this.session.savepoint(savepoint).then(() => ({ changes: 0, lastInsertRowId: 0 }))
    return result
      .then(
        response => {
          if (this.endedBy) throw this.endedBy
          return response
        },
        (err: unknown) => {
          throw this.endedBy ?? err
        },
      )
      .finally(() => {
        this.running--
        if (this.running === 0 && !this.finished) this.armIdle()
      })
  }

  private statement(tx: Transaction, sql: string, params: Params | undefined): Promise<StatementResponse> {
    if (this.endedBy) return Promise.reject(this.endedBy)
    return runStatement(tx, sql, params)
  }

  commit(): Promise<void> {
    if (this.endedBy) return Promise.reject(this.endedBy)
    this.finished = true
    this.stopTimers()
    return this.session.end(true)
  }

  rollback(): Promise<void> {
    this.finished = true
    this.stopTimers()
    return this.session.end(false).catch(() => {})
  }

  private expire(reason: SirannonError): void {
    if (this.finished) return
    this.endedBy = reason
    this.rollback()
  }

  private armIdle(): void {
    this.disarmIdle()
    this.idleTimer = setTimeout(() => this.expire(idleExpired(this.limits.idleTimeoutMs)), this.limits.idleTimeoutMs)
  }

  private disarmIdle(): void {
    if (this.idleTimer !== undefined) clearTimeout(this.idleTimer)
    this.idleTimer = undefined
  }

  private stopTimers(): void {
    this.disarmIdle()
    clearTimeout(this.totalTimer)
  }
}

/**
 * Holds the one interactive transaction that a WebSocket can have open, and rolls it back when the socket closes.
 *
 * @internal
 */
export class SocketTransactions {
  private current: OpenTransaction | undefined
  private opening = false
  private closed = false

  constructor(private readonly limits: ResolvedTransactionLimits) {}

  /**
   * Opens a transaction on the socket's execution target, so that the target's writer stays held for this socket.
   *
   * @param target - The database or the replication target that the socket executes against.
   * @param options - The write concern that the commit waits for.
   * @throws A `SirannonError` with code `TRANSACTION_ALREADY_OPEN` while the socket holds an open transaction.
   */
  async begin(target: ServerExecutionTarget, options: QueryOptions | undefined): Promise<void> {
    if (this.opening || (this.current !== undefined && this.current.endedBy === undefined)) throw alreadyOpen()
    this.opening = true
    try {
      const opened = await OpenTransaction.start(target, this.limits, options)
      if (this.closed) {
        await opened.rollback()
        throw noTransaction()
      }
      this.current = opened
    } finally {
      this.opening = false
    }
  }

  /**
   * Executes one statement inside the open transaction, after every statement that arrived before it.
   *
   * @throws A `SirannonError` with code `NO_TRANSACTION`, `TRANSACTION_IDLE_TIMEOUT`, or `TRANSACTION_TIMEOUT`.
   */
  statement(sql: string, params: Params | undefined): Promise<StatementResponse> {
    if (this.current === undefined) return Promise.reject(noTransaction())
    return this.current.run(sql, params)
  }

  /**
   * Commits the open transaction once its earlier statements finish.
   *
   * @throws A `SirannonError` with code `NO_TRANSACTION`, `TRANSACTION_IDLE_TIMEOUT`, or `TRANSACTION_TIMEOUT`, or the
   * error that SQLite raised when it refused the commit.
   */
  commit(): Promise<void> {
    const open = this.current
    if (open === undefined) return Promise.reject(noTransaction())
    if (open.endedBy) return Promise.reject(open.endedBy)
    this.current = undefined
    return open.commit()
  }

  /** Rolls back the open transaction, and does nothing when the socket holds none. */
  rollback(): Promise<void> {
    const open = this.current
    this.current = undefined
    return open === undefined ? Promise.resolve() : open.rollback()
  }

  /** Rolls back the open transaction without waiting, for a socket that has closed. */
  close(): void {
    this.closed = true
    this.rollback().catch(() => {})
  }
}
