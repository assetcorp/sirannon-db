import { SirannonError } from '../errors.js'
import type { ExecuteResult, Params } from '../types.js'
import type { DatabaseCopyStep, SQLiteConnection } from './types.js'

export interface PagePosition {
  commitId: string
  sequence: bigint
}

export interface PageLayout {
  pageSize: number
  databasePages: number
}

export interface PageImage extends PageLayout {
  serial: number
  data: Uint8Array
  installedCommitId?: string
}

export interface PageDelta extends PageLayout, PagePosition {
  previousId: string
  data: Uint8Array
}

export type PageRequest =
  | { kind: 'enable' }
  | { kind: 'capture'; prefixBytes: number }
  | { kind: 'snapshot'; first: number }
  | ({
      kind: 'install' | 'verify' | 'inspect'
      data: Uint8Array | { path: string; hash: string; prefix?: Uint8Array }
      previousId: string
      cancelled: Int32Array
      stallTimeoutMs?: number
      following?: PageDelta[]
    } & PageLayout &
      PagePosition)

export interface PageStatement {
  schemaVersion: bigint
  sql: string
  params?: Params
  nodeId: string
  txId: string
  timestamp: string
  maxChangeBytes: number
}

export interface PageStatementResult extends ExecuteResult {
  through: bigint
  wideThrough: bigint
}

type PageWriter = (request: PageStatement) => Promise<PageStatementResult | null>
export type PageProgress = (step: DatabaseCopyStep) => void
type PageAccess = (request: PageRequest, onStep?: PageProgress) => Promise<PageImage>
const access = Symbol.for('sirannon.replication.pages')
const writer = Symbol.for('sirannon.replication.page-statement')
type WithPages = SQLiteConnection & { [access]?: PageAccess; [writer]?: PageWriter }

/**
 * Gives a connection access to the pages of the database that it holds.
 * @param connection - The driver connection or its wrapper.
 * @param source - The driver's page operations or the connection that supplies them.
 * @param execute - Sends a statement and its change log updates to the writer together.
 * @internal
 */
export function bindPages(
  connection: SQLiteConnection,
  source: SQLiteConnection | PageAccess,
  execute?: PageWriter,
): void {
  const operation = typeof source === 'function' ? source : (source as WithPages)[access]
  if (operation) Object.defineProperty(connection, access, { value: operation })
  const write = typeof source === 'function' ? execute : (source as WithPages)[writer]
  if (write) Object.defineProperty(connection, writer, { value: write })
}

/**
 * Returns whether a connection that a driver opened directly can read and install database pages.
 * @param connection - A connection from the driver's `open`, which no worker forwards.
 * @returns True when the driver loaded Sirannon SQLite.
 * @internal
 */
export function readsPages(connection: SQLiteConnection): boolean {
  return typeof (connection as WithPages)[access] === 'function'
}

/**
 * Finds the worker that can execute and stamp a statement in one call.
 * @param connection - The transaction that the primary holds.
 * @returns The worker operation or undefined for a local connection.
 * @internal
 */
export function pageWriter(connection: SQLiteConnection): PageWriter | undefined {
  return (connection as WithPages)[writer]
}

/**
 * Reads pages from a snapshot or installs pages on the writer.
 * @param connection - The leased connection.
 * @param request - The pages and their database position.
 * @param onStep - Reports each part of a snapshot that the worker installs.
 * @returns The page size, page count, local commit counter, and any requested pages.
 * @internal
 */
export async function replicationPages(
  connection: SQLiteConnection,
  request: PageRequest,
  onStep?: PageProgress,
): Promise<PageImage> {
  const operation = (connection as WithPages)[access]
  if (!operation) throw new SirannonError('Page replication requires Sirannon SQLite', 'REPLICATION_ERROR')
  return operation(request, onStep)
}
