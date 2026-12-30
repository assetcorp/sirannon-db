import type { ColumnRead } from '../driver/column-reads.js'
import { bindPages, type PageImage, type PageStatementResult } from '../driver/pages.js'
import type {
  BatchSummary,
  Counted,
  DatabaseCopyStep,
  GroupRunOutcome,
  RunResult,
  SQLiteConnection,
  SQLiteStatement,
  TimeLimitedBatches,
} from '../driver/types.js'
import { toWorkerGroupStatement, type WorkerRequestBody } from './protocol.js'

/**
 * Sends one request to the writer worker and resolves with the worker's reply.
 *
 * @internal
 */
export type WorkerHostRequest = (
  request: WorkerRequestBody,
  onStep?: (step: DatabaseCopyStep) => void,
) => Promise<unknown>

/**
 * The connection calls that the writer worker host implements itself, because they track state that the host holds.
 *
 * @internal
 */
export type WorkerHostOwnCalls = Pick<SQLiteConnection, 'transaction' | 'close' | 'loadExtension'>

/**
 * What the driver inside the writer worker supports, which decides the calls that the host's statements carry.
 *
 * @internal
 */
export interface WorkerHostFeatures {
  /** `true` when the worker's driver reports row counts, so that statements carry the counted calls. */
  countsRows: boolean
  /** `true` when the worker's driver interrupts a statement past a time limit, so that statements carry `withTimeLimit`. */
  limitsTime: boolean
}

type TimeLimit = { timeLimitMs?: number }

function countedCalls(
  request: WorkerHostRequest,
  sql: string,
  limit: TimeLimit,
): Pick<SQLiteStatement, 'allCounted' | 'getCounted' | 'allRawCounted'> {
  return {
    allCounted: <T = unknown>(...params: unknown[]) =>
      request({ kind: 'allCounted', sql, params, ...limit }) as Promise<Counted<T[]>>,
    getCounted: <T = unknown>(...params: unknown[]) =>
      request({ kind: 'getCounted', sql, params, ...limit }) as Promise<Counted<T | undefined>>,
    allRawCounted: <T = unknown>(...params: unknown[]) =>
      request({ kind: 'allRawCounted', sql, params, ...limit }) as Promise<Counted<T[]>>,
  }
}

function hostStatement(
  request: WorkerHostRequest,
  features: WorkerHostFeatures,
  sql: string,
  limit: TimeLimit,
): SQLiteStatement {
  const statement: SQLiteStatement = {
    all: <T = unknown>(...params: unknown[]) => request({ kind: 'all', sql, params, ...limit }) as Promise<T[]>,
    get: <T = unknown>(...params: unknown[]) =>
      request({ kind: 'get', sql, params, ...limit }) as Promise<T | undefined>,
    run: (...params: unknown[]) => request({ kind: 'run', sql, params, ...limit }) as Promise<RunResult>,
    allRaw: <T = unknown>(...params: unknown[]) => request({ kind: 'allRaw', sql, params, ...limit }) as Promise<T[]>,
    allWithColumns: (limits, ...params) =>
      request({ kind: 'allWithColumns', sql, limits, params, ...limit }) as Promise<ColumnRead>,
    ...(features.countsRows ? countedCalls(request, sql, limit) : {}),
  }
  if (features.limitsTime && limit.timeLimitMs === undefined) {
    statement.withTimeLimit = timeLimitMs => hostStatement(request, features, sql, { timeLimitMs })
  }
  return statement
}

function hostBatches(request: WorkerHostRequest, limit: TimeLimit): TimeLimitedBatches {
  return {
    runBatch: (sql, paramsBatch) =>
      request({ kind: 'runBatch', sql, paramsBatch: paramsBatch as unknown[][], ...limit }) as Promise<RunResult[]>,
    runBatchSummary: (sql, paramsBatch) =>
      request({
        kind: 'runBatchSummary',
        sql,
        paramsBatch: paramsBatch as unknown[][],
        ...limit,
      }) as Promise<BatchSummary>,
  }
}

/**
 * Returns the connection whose calls the writer worker host sends to the worker thread.
 *
 * @param request - Sends one request to the worker.
 * @param features - What the worker's driver supports.
 * @param ownCalls - The transaction, close, and extension calls that the host implements.
 * @returns The connection that Sirannon writes through.
 * @internal
 */
export function workerHostConnection(
  request: WorkerHostRequest,
  features: WorkerHostFeatures,
  ownCalls: WorkerHostOwnCalls,
): SQLiteConnection {
  const unlimited: TimeLimit = {}
  const connection: SQLiteConnection = {
    exec: sql => request({ kind: 'exec', sql }) as Promise<void>,
    prepare: async sql => hostStatement(request, features, sql, unlimited),
    ...hostBatches(request, unlimited),
    ...(features.limitsTime ? { withTimeLimit: (timeLimitMs: number) => hostBatches(request, { timeLimitMs }) } : {}),
    runGroup: (units, opening) =>
      request({
        kind: 'runGroup',
        units: units.map(unit => ({ statements: unit.statements.map(toWorkerGroupStatement) })),
        ...(opening === undefined ? {} : { opening: toWorkerGroupStatement(opening) }),
      }) as Promise<GroupRunOutcome[]>,
    copyRunsOffCallerThread: true,
    copyDatabase: copyRequest =>
      request(
        {
          kind: 'copyDatabase',
          destPath: copyRequest.destPath,
          pagesPerStep: copyRequest.pagesPerStep,
          ...(copyRequest.stallTimeoutMs === undefined ? {} : { stallTimeoutMs: copyRequest.stallTimeoutMs }),
        },
        copyRequest.onStep,
      ) as Promise<DatabaseCopyStep>,
    startChangeCapture: async () => {
      await request({ kind: 'startChangeCapture' })
    },
    takeCapturedChanges: () => request({ kind: 'takeCapturedChanges' }) as Promise<Uint8Array>,
    stopChangeCapture: async () => {
      await request({ kind: 'stopChangeCapture' })
    },
    applyCapturedChanges: async changes => {
      await request({ kind: 'applyCapturedChanges', changes })
    },
    permitSchemaWrites: async () => {
      await request({ kind: 'permitSchemaWrites' })
    },
    ...ownCalls,
  }
  bindPages(
    connection,
    operation => request({ kind: 'pages', request: operation }) as Promise<PageImage>,
    statement => request({ kind: 'pageStatement', statement }) as Promise<PageStatementResult | null>,
  )
  return connection
}
