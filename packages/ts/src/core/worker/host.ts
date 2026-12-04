import type { MessagePort, Worker } from 'node:worker_threads'
import type { ConnectionPolicy } from '../connection-settings.js'
import type { DatabaseCopyStep, DriverWorkerEntry, OpenOptions, SQLiteConnection } from '../driver/types.js'
import { SirannonError } from '../errors.js'
import { busyTimeoutWriters } from '../system-catalog/busy-timeout.js'
import { workerHostConnection } from './host-connection.js'
import { LateReplies } from './late-replies.js'
import {
  clearPendingTimers,
  copyStallDeadline,
  failedReplyError,
  type PendingRequest,
  unresponsiveError,
} from './pending-request.js'
import {
  canCarryBegin,
  leftTransactionUnbegun,
  type WorkerRequest,
  type WorkerRequestBody,
  type WorkerResponse,
} from './protocol.js'
import { acquireWriterChannel } from './threads.js'

export const DEFAULT_WRITE_TIMEOUT_MS = 30_000
const DEFAULT_MAX_RESTARTS = 5

export interface WorkerHostOptions {
  pool?: { size: number }
  policy?: ConnectionPolicy
  writeTimeoutMs?: number
  maxRestarts?: number
  countsRows?: boolean
  limitsTime?: boolean
  encryptionKey?: () => Promise<Uint8Array>
}

type OpenRequest = Extract<WorkerRequest, { kind: 'open' }>

export class WriterWorker {
  private worker: Worker | MessagePort | null = null
  private release?: (close?: Promise<unknown>) => Promise<void>
  private readonly pending = new Map<number, PendingRequest>()
  private readonly late = new LateReplies()
  private nextId = 1
  private ready: Promise<void> = Promise.resolve()
  private starting = true
  private closed = false
  private closing?: Promise<void>
  private fatal: Error | null = null
  private transactionOpen = false
  private beginPending = false
  private beginCarrier: number | null = null
  private lostTransaction: SirannonError | null = null
  private restarts = 0
  private readonly loadedExtensions: string[] = []
  readonly connection: SQLiteConnection

  private constructor(
    private readonly openRequest: Omit<OpenRequest, 'id'>,
    private readonly timeoutMs: number,
    private readonly maxRestarts: number,
    private readonly countsRows: boolean,
    private readonly limitsTime: boolean,
    private readonly pool: WorkerHostOptions['pool'],
    private readonly encryptionKey: (() => Promise<Uint8Array>) | undefined,
  ) {
    this.connection = this.makeConnection()
    if (openRequest.policy?.pragmas.busy_timeout !== undefined)
      busyTimeoutWriters.set(this.connection, async milliseconds => {
        await this.request({ kind: 'setBusyTimeout', milliseconds })
      })
  }

  static async start(
    entry: DriverWorkerEntry,
    path: string,
    options: OpenOptions,
    workerOptions?: WorkerHostOptions,
  ): Promise<WriterWorker> {
    const worker = new WriterWorker(
      { kind: 'open', entry, path, options, policy: workerOptions?.policy },
      workerOptions?.writeTimeoutMs ?? DEFAULT_WRITE_TIMEOUT_MS,
      workerOptions?.maxRestarts ?? DEFAULT_MAX_RESTARTS,
      workerOptions?.countsRows === true,
      workerOptions?.limitsTime === true,
      workerOptions?.pool,
      workerOptions?.encryptionKey,
    )
    worker.spawn()
    try {
      await worker.ready
    } catch (err) {
      await worker.close().catch(() => undefined)
      throw err
    }
    worker.starting = false
    return worker
  }

  private spawn(): void {
    this.ready = acquireWriterChannel(
      this.pool,
      reply => this.onResponse(reply),
      error => this.fault(error),
    ).then(async channel => {
      if (this.closed) {
        await channel.release()
        throw new SirannonError('Writer worker is closed', 'WRITER_WORKER_CLOSED')
      }
      this.worker = channel.port
      this.release = channel.release
      await this.openOnWorker()
      await this.reloadExtensionsOntoRestartedConnection()
    })
    this.ready.catch(() => {})
  }

  private async openOnWorker(): Promise<void> {
    if (!this.encryptionKey) {
      await this.send(this.openRequest)
      return
    }
    const openingWorker = this.worker
    const key = await this.encryptionKey()
    try {
      if (openingWorker !== this.worker || this.closed)
        throw new SirannonError('Writer connection changed during open', 'WRITER_WORKER_EXIT')
      const options = { ...this.openRequest.options, encryption: { key } }
      await this.send({ ...this.openRequest, options }, undefined, [key.buffer as ArrayBuffer])
    } finally {
      if (key.buffer.byteLength > 0) key.fill(0)
    }
  }

  private async reloadExtensionsOntoRestartedConnection(): Promise<void> {
    for (const path of this.loadedExtensions) {
      await this.send({ kind: 'loadExtension', path })
    }
  }

  private onResponse(res: WorkerResponse): void {
    if ('kind' in res) {
      this.onCopyStep(res.id, res.step)
      return
    }
    const entry = this.pending.get(res.id)
    if (!entry) {
      this.late.settle(res.id, res.ok ? { ok: true, value: res.value } : { ok: false, error: res.error })
      return
    }
    this.pending.delete(res.id)
    clearPendingTimers(entry)
    if (res.ok) {
      entry.resolve(res.value)
      return
    }
    const failure = failedReplyError(entry, res.error)
    if (res.id === this.beginCarrier && leftTransactionUnbegun(res.error)) this.loseTransaction(failure.message)
    entry.reject(failure)
  }

  private loseTransaction(reason: string): void {
    if (!this.transactionOpen || this.lostTransaction) return
    this.lostTransaction = new SirannonError(
      `The writer worker never began this transaction, so it accepts no further statements: ${reason}`,
      'TRANSACTION_ERROR',
    )
  }

  private onCopyStep(id: number, step: DatabaseCopyStep): void {
    const entry = this.pending.get(id)
    if (!entry) return
    if (entry.timer) {
      clearTimeout(entry.timer)
      entry.timer = entry.deadlineMs > 0 ? setTimeout(() => this.onDeadline(id), entry.deadlineMs) : null
      entry.timer?.unref?.()
    }
    try {
      entry.onStep?.(step)
    } catch (err) {
      this.pending.delete(id)
      clearPendingTimers(entry)
      try {
        this.worker?.postMessage({ kind: 'cancel', id }, [])
      } catch {}
      entry.reject(err instanceof Error ? err : new Error(String(err)))
    }
  }

  private rejectPending(id: number, err: Error): void {
    const entry = this.pending.get(id)
    if (!entry) return
    this.pending.delete(id)
    clearPendingTimers(entry)
    entry.reject(err)
  }

  private expirePending(id: number, waitedMs: number): void {
    const entry = this.pending.get(id)
    if (!entry) return
    this.rejectPending(id, this.late.expect(id, entry.kind, unresponsiveError(waitedMs, entry.kind)))
  }

  private onDeadline(id: number): void {
    const entry = this.pending.get(id)
    if (!entry) return
    const worker = this.worker
    if (!entry.cancellable || !worker) {
      this.expirePending(id, entry.deadlineMs)
      return
    }
    try {
      worker.postMessage({ kind: 'cancel', id }, [])
    } catch {
      this.expirePending(id, entry.deadlineMs)
      return
    }
    entry.graceTimer = setTimeout(() => {
      this.expirePending(id, entry.deadlineMs * 2)
    }, entry.deadlineMs)
    entry.graceTimer.unref?.()
  }

  private fault(errLike: unknown): void {
    if (this.fatal) return
    const err = errLike instanceof Error ? errLike : new SirannonError(String(errLike), 'WRITER_WORKER_ERROR')
    const release = this.release
    this.release = undefined
    this.worker = null
    if (this.transactionOpen) {
      this.lostTransaction = new SirannonError(
        `The writer worker failed inside this transaction, so SQLite rolled the transaction back and it accepts no further statements: ${err.message}`,
        'WRITER_WORKER_EXIT',
      )
    }
    for (const entry of this.pending.values()) {
      clearPendingTimers(entry)
      entry.reject(err)
    }
    this.pending.clear()
    this.late.abandonAll()
    if (this.closed) return
    void release?.().catch(() => {})

    if (this.starting) {
      this.fatal = err
      this.ready = Promise.reject(err)
      this.ready.catch(() => {})
      return
    }

    this.restarts++
    if (this.restarts > this.maxRestarts) {
      this.fatal = new SirannonError(
        `Writer worker failed ${this.restarts} times and will not restart: ${err.message}`,
        'WRITER_WORKER_FATAL',
      )
      this.ready = Promise.reject(this.fatal)
      this.ready.catch(() => {})
      return
    }
    this.spawn()
  }

  private send(
    request: WorkerRequestBody,
    onStep?: (step: DatabaseCopyStep) => void,
    transfer: ArrayBuffer[] = [],
  ): Promise<unknown> {
    const worker = this.worker
    if (!worker) {
      return Promise.reject(
        this.fatal ?? new SirannonError('Writer worker is unavailable', 'WRITER_WORKER_UNAVAILABLE'),
      )
    }
    const id = this.nextId++
    const carriesBegin = this.beginPending && canCarryBegin(request.kind)
    if (carriesBegin) {
      this.beginPending = false
      this.beginCarrier = id
    }
    const message = (carriesBegin ? { ...request, id, begin: true } : { ...request, id }) as WorkerRequest
    const closeDeadline = this.timeoutMs || DEFAULT_WRITE_TIMEOUT_MS
    const deadlineMs = request.kind === 'close' ? closeDeadline : (copyStallDeadline(request) ?? this.timeoutMs)
    return new Promise<unknown>((resolve, reject) => {
      let timer: NodeJS.Timeout | null = null
      if (deadlineMs > 0) {
        timer = setTimeout(() => this.onDeadline(id), deadlineMs)
        timer.unref?.()
      }
      const cancellable = request.kind !== 'open' && request.kind !== 'close' && request.kind !== 'loadExtension'
      this.pending.set(id, {
        resolve,
        reject,
        timer,
        graceTimer: null,
        deadlineMs,
        cancellable,
        kind: request.kind,
        ...(onStep ? { onStep } : {}),
      })
      try {
        worker.postMessage(message, transfer)
      } catch (err) {
        this.pending.delete(id)
        if (timer) clearTimeout(timer)
        const failure = new SirannonError(
          `Failed to hand work to the writer worker: ${err instanceof Error ? err.message : String(err)}`,
          'WRITER_WORKER_POST_FAILED',
        )
        if (carriesBegin) this.loseTransaction(failure.message)
        reject(failure)
      }
    })
  }

  private request(request: WorkerRequestBody, onStep?: (step: DatabaseCopyStep) => void): Promise<unknown> {
    if (this.fatal) return Promise.reject(this.fatal)
    if (this.lostTransaction) return Promise.reject(this.lostTransaction)
    if (this.closed) return Promise.reject(new SirannonError('Writer worker is closed', 'WRITER_WORKER_CLOSED'))
    return this.ready
      .then(() => this.send(request, onStep))
      .then(value => {
        this.restarts = 0
        return value
      })
  }

  private makeConnection(): SQLiteConnection {
    const conn: SQLiteConnection = workerHostConnection(
      (request, onStep) => this.request(request, onStep),
      { countsRows: this.countsRows, limitsTime: this.limitsTime },
      {
        loadExtension: async (extensionPath: string) => {
          await this.request({ kind: 'loadExtension', path: extensionPath })
          if (!this.loadedExtensions.includes(extensionPath)) this.loadedExtensions.push(extensionPath)
        },
        transaction: async fn => {
          this.transactionOpen = true
          this.beginPending = true
          try {
            const result = await fn(conn)
            if (!this.beginPending) await conn.exec('COMMIT')
            return result
          } catch (err) {
            try {
              if (!this.beginPending) await conn.exec('ROLLBACK')
            } catch {}
            throw err
          } finally {
            this.transactionOpen = false
            this.beginPending = false
            this.beginCarrier = null
            this.lostTransaction = null
          }
        },
        close: () => this.close(),
      },
    )
    return conn
  }

  close(): Promise<void> {
    this.closing ??= this.closeChannel()
    return this.closing
  }

  private async closeChannel(): Promise<void> {
    this.closed = true
    try {
      if (this.worker) await this.release?.(this.send({ kind: 'close' }))
    } finally {
      this.late.abandonAll()
      this.release = undefined
      this.worker = null
      for (const entry of this.pending.values()) {
        clearPendingTimers(entry)
        entry.reject(new SirannonError('Writer worker is closed', 'WRITER_WORKER_CLOSED'))
      }
      this.pending.clear()
    }
  }
}
