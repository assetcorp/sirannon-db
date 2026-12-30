import type { MessagePort } from 'node:worker_threads'
import { type ConnectionPolicy, openConfigured } from '../connection-settings.js'
import { replicationPages } from '../driver/pages.js'
import { addRowCounts, type RowCounts, rowCountsOf, withRowCounts } from '../driver/row-counts.js'
import type {
  GroupRunOutcome,
  SQLiteConnection,
  SQLiteDriver,
  SQLiteStatement,
  TimeLimitedBatches,
} from '../driver/types.js'
import { SirannonError } from '../errors.js'
import { timeLimitedBatches, timeLimitedStatement } from '../execution-deadline.js'
import { executeGroup } from '../group-executor.js'
import { setBusyTimeout } from '../system-catalog/busy-timeout.js'
import { executePageStatement } from './page-statement.js'
import {
  serializeError,
  WORKER_BEGIN_FAILED_CODE,
  WORKER_CANCELLED_CODE,
  WORKER_COPY_STOPPED_CODE,
  type WorkerCancel,
  type WorkerRequest,
  type WorkerResult,
} from './protocol.js'

const STATEMENT_CACHE_CAPACITY = 128

interface CachedStatement {
  sql: string
  statement: SQLiteStatement
  owner: Map<string, CachedStatement>
}

const singleUse = new Set<CachedStatement>()

interface RunningCopy {
  aborted: boolean
  finished?: Promise<unknown>
}

/**
 * Serves one writer connection on its message port.
 *
 * @param port - The channel that receives this database's requests.
 * @internal
 */
export function serveWriter(port: MessagePort): void {
  let connection: SQLiteConnection | null = null
  const statements = new Map<string, CachedStatement>()

  function requireConnection(): SQLiteConnection {
    if (!connection) {
      throw new SirannonError(
        'Writer worker received a command before the connection was opened',
        'WRITER_WORKER_NOT_OPEN',
      )
    }
    return connection
  }

  async function statementFor(sql: string): Promise<SQLiteStatement> {
    const conn = requireConnection()
    let cached = statements.get(sql)
    if (cached) {
      singleUse.delete(cached)
      statements.delete(sql)
      statements.set(sql, cached)
      return cached.statement
    }
    cached = { sql, statement: await conn.prepare(sql), owner: statements }
    statements.set(sql, cached)
    if (statements.size > STATEMENT_CACHE_CAPACITY) {
      const oldest = statements.values().next().value
      if (oldest) {
        statements.delete(oldest.sql)
        singleUse.delete(oldest)
      }
    }
    singleUse.add(cached)
    if (singleUse.size > STATEMENT_CACHE_CAPACITY) {
      const oldest = singleUse.values().next().value
      if (oldest) {
        oldest.owner.delete(oldest.sql)
        singleUse.delete(oldest)
      }
    }
    return cached.statement
  }

  function missingCountedCall(call: string): SirannonError {
    return new SirannonError(
      `The driver rebuilt inside the writer worker opens statements without ${call}, so it reports no row counts`,
      'ROW_COUNTS_UNSUPPORTED',
    )
  }

  async function limitedStatementFor(sql: string, timeLimitMs: number | undefined): Promise<SQLiteStatement> {
    return timeLimitedStatement(await statementFor(sql), timeLimitMs)
  }

  async function allCounted(sql: string, params: unknown[], timeLimitMs: number | undefined): Promise<WorkerResult> {
    const stmt = await limitedStatementFor(sql, timeLimitMs)
    if (!stmt.allCounted) throw missingCountedCall('allCounted')
    return stmt.allCounted(...params)
  }

  async function getCounted(sql: string, params: unknown[], timeLimitMs: number | undefined): Promise<WorkerResult> {
    const stmt = await limitedStatementFor(sql, timeLimitMs)
    if (!stmt.getCounted) throw missingCountedCall('getCounted')
    return stmt.getCounted(...params)
  }

  async function allRawCounted(sql: string, params: unknown[], timeLimitMs: number | undefined): Promise<WorkerResult> {
    const stmt = await limitedStatementFor(sql, timeLimitMs)
    if (!stmt.allRaw) return allCounted(sql, params, timeLimitMs)
    if (!stmt.allRawCounted) throw missingCountedCall('allRawCounted')
    return stmt.allRawCounted(...params)
  }

  function batchesFor(conn: SQLiteConnection, timeLimitMs: number | undefined): Partial<TimeLimitedBatches> {
    return timeLimitMs === undefined ? conn : timeLimitedBatches(conn, timeLimitMs)
  }

  async function open(
    entry: { specifier: string; exportName?: string; config?: unknown },
    path: string,
    options: unknown,
    policy?: ConnectionPolicy,
  ) {
    const module: Record<string, unknown> = await import(entry.specifier)
    const factory = module[entry.exportName ?? 'default']
    if (typeof factory !== 'function') {
      throw new SirannonError(
        `Driver worker entry '${entry.specifier}' has no callable export '${entry.exportName ?? 'default'}'`,
        'WRITER_WORKER_BAD_ENTRY',
      )
    }
    const driver = (factory as (config?: unknown) => SQLiteDriver)(entry.config)
    const openOptions = options as Parameters<SQLiteDriver['open']>[1]
    try {
      connection = policy
        ? await openConfigured(driver, path, openOptions, policy)
        : await driver.open(path, openOptions)
    } finally {
      openOptions?.encryption?.key.fill(0)
    }
  }

  function captureCall<
    K extends 'startChangeCapture' | 'takeCapturedChanges' | 'stopChangeCapture' | 'applyCapturedChanges',
  >(call: K): NonNullable<SQLiteConnection[K]> {
    const conn = requireConnection()
    const member = conn[call]
    if (!member) {
      throw new SirannonError(
        'The driver rebuilt inside the writer worker opens connections that cannot record their changes, so a key change cannot run on it',
        'ENCRYPTION_UNSUPPORTED',
      )
    }
    return member.bind(conn) as NonNullable<SQLiteConnection[K]>
  }

  const runningCopies = new Map<number, RunningCopy>()

  async function closeConnection(): Promise<void> {
    const copies = Array.from(runningCopies.values(), copy => {
      copy.aborted = true
      return copy.finished
    })
    await Promise.allSettled(copies)
    for (const statement of statements.values()) singleUse.delete(statement)
    statements.clear()
    if (connection) await connection.close()
    connection = null
  }

  async function dispatch(req: WorkerRequest): Promise<WorkerResult> {
    switch (req.kind) {
      case 'setBusyTimeout':
        return setBusyTimeout(requireConnection(), req.milliseconds)
      case 'open':
        await open(req.entry, req.path, req.options, req.policy)
        return undefined
      case 'exec':
        await requireConnection().exec(req.sql)
        return undefined
      case 'run':
        return (await limitedStatementFor(req.sql, req.timeLimitMs)).run(...req.params)
      case 'pageStatement':
        return executePageStatement(requireConnection(), req.statement)
      case 'get':
        return (await limitedStatementFor(req.sql, req.timeLimitMs)).get(...req.params)
      case 'all':
        return (await limitedStatementFor(req.sql, req.timeLimitMs)).all(...req.params)
      case 'allWithColumns': {
        const stmt = await limitedStatementFor(req.sql, req.timeLimitMs)
        if (!stmt.allWithColumns)
          throw new SirannonError('The writer driver cannot return column details', 'COLUMN_DETAILS_UNSUPPORTED')
        return stmt.allWithColumns(req.limits, ...req.params)
      }
      case 'allRaw': {
        const stmt = await limitedStatementFor(req.sql, req.timeLimitMs)
        return stmt.allRaw ? stmt.allRaw(...req.params) : stmt.all(...req.params)
      }
      case 'allCounted':
        return allCounted(req.sql, req.params, req.timeLimitMs)
      case 'getCounted':
        return getCounted(req.sql, req.params, req.timeLimitMs)
      case 'allRawCounted':
        return allRawCounted(req.sql, req.params, req.timeLimitMs)
      case 'runBatch': {
        const batches = batchesFor(requireConnection(), req.timeLimitMs)
        if (batches.runBatch) return batches.runBatch(req.sql, req.paramsBatch)
        const stmt = await statementFor(req.sql)
        return Promise.all(req.paramsBatch.map(params => stmt.run(...params)))
      }
      case 'runBatchSummary': {
        const batches = batchesFor(requireConnection(), req.timeLimitMs)
        if (batches.runBatchSummary) return batches.runBatchSummary(req.sql, req.paramsBatch)
        const stmt = await statementFor(req.sql)
        let changes = 0
        let counts: RowCounts | undefined
        for (const params of req.paramsBatch) {
          const result = await stmt.run(...params)
          changes += result.changes
          counts = addRowCounts(counts, rowCountsOf(result))
        }
        return withRowCounts({ rowsLoaded: req.paramsBatch.length, changes }, counts)
      }
      case 'runGroup': {
        const outcomes = await executeGroup(requireConnection(), req.units, req.opening)
        return outcomes.map<GroupRunOutcome>(outcome => {
          if (outcome.ok) return { ok: true, results: outcome.values }
          const error = serializeError(outcome.error)
          return outcome.statementRowCounts
            ? { ok: false, error, statementRowCounts: outcome.statementRowCounts }
            : { ok: false, error }
        })
      }
      case 'loadExtension': {
        const conn = requireConnection()
        if (!conn.loadExtension) {
          throw new SirannonError(
            'The driver rebuilt inside the writer worker opens connections without an extension loading call',
            'EXTENSION_ERROR',
          )
        }
        await conn.loadExtension(req.path)
        return undefined
      }
      case 'copyDatabase': {
        const conn = requireConnection()
        if (!conn.copyDatabase) {
          throw new SirannonError(
            'The driver rebuilt inside the writer worker opens connections without a stepped copy call',
            'BACKUP_UNSUPPORTED',
          )
        }
        const copy: RunningCopy = { aborted: false }
        runningCopies.set(req.id, copy)
        try {
          copy.finished = conn.copyDatabase({
            destPath: req.destPath,
            pagesPerStep: req.pagesPerStep,
            onStep: step => {
              if (copy.aborted) {
                throw new SirannonError('The caller stopped this copy', WORKER_COPY_STOPPED_CODE)
              }
              port.postMessage({ id: req.id, kind: 'copyStep', step })
              return req.pagesPerStep
            },
          })
          return await copy.finished
        } finally {
          runningCopies.delete(req.id)
        }
      }
      case 'startChangeCapture':
        await captureCall('startChangeCapture')()
        return undefined
      case 'takeCapturedChanges':
        return captureCall('takeCapturedChanges')()
      case 'stopChangeCapture':
        await captureCall('stopChangeCapture')()
        return undefined
      case 'applyCapturedChanges':
        await captureCall('applyCapturedChanges')(req.changes)
        return undefined
      case 'permitSchemaWrites':
        await requireConnection().permitSchemaWrites?.()
        return undefined
      case 'close':
        return closeConnection()
    }
  }

  async function begin(): Promise<void> {
    try {
      await requireConnection().exec('BEGIN')
    } catch (err) {
      throw new SirannonError(
        `SQLite could not begin the transaction: ${err instanceof Error ? err.message : String(err)}`,
        WORKER_BEGIN_FAILED_CODE,
      )
    }
  }

  const cancelledIds = new Set<number>()
  let latestDispatchedId = 0

  async function handle(req: WorkerRequest, queued = true): Promise<void> {
    if (queued) latestDispatchedId = req.id
    if (cancelledIds.delete(req.id)) {
      port.postMessage({
        id: req.id,
        ok: false,
        error: {
          message: 'The caller abandoned this operation before the worker reached it, so it was not run',
          name: 'SirannonError',
          code: WORKER_CANCELLED_CODE,
        },
      })
      return
    }
    try {
      if (req.begin === true) await begin()
      if (req.kind === 'pages') {
        const value = await replicationPages(requireConnection(), req.request, step => {
          port.postMessage({ id: req.id, kind: 'copyStep', step })
        })
        const { buffer, byteOffset, byteLength } = value.data
        const prefix = req.request.kind === 'capture' ? req.request.prefixBytes : 0
        const transfer =
          byteLength &&
          byteOffset === prefix &&
          buffer instanceof ArrayBuffer &&
          buffer.byteLength === prefix + byteLength
        port.postMessage({ id: req.id, ok: true, value }, transfer ? [buffer] : [])
        return
      }
      const value = await dispatch(req)
      port.postMessage({ id: req.id, ok: true, value })
    } catch (err) {
      port.postMessage({ id: req.id, ok: false, error: serializeError(err) })
    }
  }

  function settleDeliveredMessages(): Promise<void> {
    return new Promise(resolve => setImmediate(resolve))
  }

  let tail: Promise<void> = Promise.resolve()
  port.once('close', () => {
    for (const copy of runningCopies.values()) copy.aborted = true
    void tail.then(closeConnection).catch(() => undefined)
  })
  port.on('message', (msg: WorkerRequest | WorkerCancel) => {
    if (msg.kind === 'cancel') {
      const copy = runningCopies.get(msg.id)
      if (copy) {
        copy.aborted = true
        return
      }
      if (msg.id > latestDispatchedId) cancelledIds.add(msg.id)
      return
    }
    if (msg.kind === 'copyDatabase') {
      void handle(msg, false)
      return
    }
    tail = tail.then(settleDeliveredMessages).then(() => handle(msg))
  })
}
