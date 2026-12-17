import { SirannonError } from '../errors.js'
import type { SQLiteConnection } from './types.js'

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
}

export type PageRequest =
  | { kind: 'enable' | 'capture' }
  | { kind: 'snapshot'; first: number }
  | ({
      kind: 'install' | 'verify'
      data: Uint8Array | { path: string; hash: string }
      previousId: string
      cancelled: Int32Array
    } & PageLayout &
      PagePosition)

type PageAccess = (request: PageRequest) => Promise<PageImage>
const access = Symbol.for('sirannon.replication.pages')
type WithPages = SQLiteConnection & { [access]?: PageAccess }

/**
 * Gives a connection access to the pages of the database that it holds.
 * @param connection - The driver connection or its wrapper.
 * @param source - The driver's page operations or the connection that supplies them.
 * @internal
 */
export function bindPages(connection: SQLiteConnection, source: SQLiteConnection | PageAccess): void {
  const operation = typeof source === 'function' ? source : (source as WithPages)[access]
  if (operation) Object.defineProperty(connection, access, { value: operation })
}

/**
 * Asks the driver to copy or install SQLite pages while the caller holds the writer.
 * @param connection - The leased connection.
 * @param request - The pages and their database position.
 * @returns The page size, page count, local commit counter, and any requested pages.
 * @internal
 */
export async function replicationPages(connection: SQLiteConnection, request: PageRequest): Promise<PageImage> {
  const operation = (connection as WithPages)[access]
  if (!operation) throw new SirannonError('Page replication requires Sirannon SQLite', 'REPLICATION_ERROR')
  return operation(request)
}
