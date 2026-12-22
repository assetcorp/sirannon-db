import type { ChangeOperation } from './query-types.js'

/** The metrics that Sirannon reports after each statement finishes.
 * @public
 */
export interface QueryMetrics {
  /** The identifier of the database that the statement executed against. */
  databaseId: string
  /** The statement that executed. */
  sql: string
  /** The statement's duration, in milliseconds. */
  durationMs: number
  /** The number of rows that a read returns, and absent for a write or a failed statement. */
  rowsReturned?: number
  /** The number of rows that a write changes, and absent for a read or a failed statement. */
  changes?: number
  /**
   * The number of table and index rows that SQLite read while it executed the
   * statement, including the work of every trigger that the statement fired.
   * Sirannon sets it on every statement, failed or not, when the driver
   * reports `rowCounts`, as `betterSqlite3({ rowCounts: true })` does. When
   * the caller receives `WRITER_WORKER_TIMEOUT`, Sirannon waits for the writer
   * worker to answer, then reports the statement with the counts that the
   * worker sends, so these metrics can arrive after the caller's error.
   * Sirannon leaves it absent when the driver counts no rows, and when the
   * writer worker crashes, exits, or closes before it answers.
   */
  rowsRead?: number
  /**
   * The number of rows that the statement inserted, updated, or deleted, plus
   * the index entries that it inserted, including the writes of every trigger
   * that the statement fired. Sirannon sets it whenever it sets `rowsRead`.
   */
  rowsWritten?: number
  /**
   * `'live'` when a live query executed the statement, whether to read its
   * first rows, to read a second time, or to check the rows that a
   * transaction changed. Sirannon leaves it absent on every other statement.
   */
  source?: 'live'
  /** True when the statement threw. */
  error?: boolean
}

/** The metrics that Sirannon reports when the registry opens or closes a database.
 * @public
 */
export interface ConnectionMetrics {
  /** The identifier of the database that the registry opened or closed. */
  databaseId: string
  /** The file path of the SQLite database. */
  path: string
  /** The most read connections that the database's pool opens as reads need them, which is 0 on close. */
  readerCount: number
  /** Whether the registry opened or closed the database. */
  event: 'open' | 'close'
}

/** The metrics for one change event and its delivery to subscribers.
 * @public
 */
export interface CDCMetrics {
  /** The identifier of the database that the change comes from. */
  databaseId: string
  /** The table that contains the changed row. */
  table: string
  /** Whether the change inserted, updated, or deleted the row. */
  operation: ChangeOperation
  /** The number of subscribers whose filter matches the event and that Sirannon delivers it to, which is zero when none matches. */
  subscriberCount: number
}

/** The report that Sirannon makes when it keeps failing to delete the expired changes of one database.
 * @public
 */
export interface ChangeLogFailureMetrics {
  /** The identifier of the database whose change log grows. */
  databaseId: string
  /** The error of the last try. */
  error: Error
}

/** The callbacks that receive Sirannon's metrics. Sirannon ignores an error that a callback throws and a promise that it returns, so a failing callback leaves the database's work unaffected.
 * @public
 */
export interface MetricsConfig {
  /** Sirannon calls this once each statement finishes, whether the statement succeeded or threw. */
  onQueryComplete?: (metrics: QueryMetrics) => void
  /** Sirannon calls this when the registry opens a database. */
  onConnectionOpen?: (metrics: ConnectionMetrics) => void
  /** Sirannon calls this when the registry closes a database. */
  onConnectionClose?: (metrics: ConnectionMetrics) => void
  /** The callback for each change event that Sirannon dispatches to a database's subscribers, both those of `Database.on` and those of a server's WebSocket connections. */
  onCDCEvent?: (metrics: CDCMetrics) => void
  /** Sirannon calls this when five tries in a row to delete a database's expired changes have failed, for example because another process holds the write lock, so that you learn that the change log grows. It keeps trying, and calls this again only after a try has succeeded in between. */
  onChangeLogFailure?: (metrics: ChangeLogFailureMetrics) => void
}
