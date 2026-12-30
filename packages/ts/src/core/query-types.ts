import type { ColumnDetail, ReadTruncation } from './driver/column-reads.js'

/** The values to bind to a statement, as an object for named parameters or an array for positional ones.
 * @public
 */
export type Params = Record<string, unknown> | unknown[]

/** Which nodes must acknowledge a write before the call returns.
 * @public
 */
export type WriteConcernLevel = 'local' | 'majority' | 'all'

/** Which nodes must acknowledge a write, and how long the caller waits for their acknowledgements.
 * @public
 */
export interface WriteConcern {
  /** Which nodes must acknowledge the write before the call returns. */
  level: WriteConcernLevel
  /** The number of milliseconds to wait for those acknowledgements before the call fails. */
  timeoutMs?: number
}

/** How current the data must be before a node serves a read.
 * @public
 */
export type ReadConcernLevel = 'local' | 'majority' | 'linearizable'

/** How current the data must be before a node serves a read.
 * @public
 */
export interface ReadConcern {
  /** The level that the node must confirm before it responds. */
  level: ReadConcernLevel
}

/**
 * The time limit of a call that executes SQL.
 *
 * @public
 */
export interface ExecutionTimeoutOptions {
  /**
   * The most milliseconds that the call can take once it starts executing on its connection, as an integer from 1 to
   * 2147483647, which covers every statement of a transaction and the time between them. When the limit passes,
   * SQLite stops the statement that is executing, Sirannon rolls back the call's transaction, and the call fails with
   * an `ExecutionTimeoutError` whose code is `EXECUTION_TIMEOUT`, so the call writes nothing. Sirannon never stops a
   * `COMMIT`, and it checks the time once more before it commits. A write with a limit commits alone, outside
   * Sirannon's group commit. Only a driver that reports `executionTimeouts` accepts the limit, and any other driver
   * fails the call with `EXECUTION_TIMEOUT_UNSUPPORTED` before it executes anything.
   */
  executionTimeoutMs?: number
}

/** Per-statement settings that you pass with the SQL and its parameters.
 * @public
 */
export interface QueryOptions extends ExecutionTimeoutOptions {
  /** The acknowledgements that a write waits for; in coordinator mode, the replication engine applies 'majority' when you omit it. */
  writeConcern?: WriteConcern
  /** How current the data must be for a read; in coordinator mode, the replication engine enforces it and applies 'majority' when you omit it, while in static mode the engine ignores the setting. */
  readConcern?: ReadConcern
  /**
   * Whether a read uses only the pages on disk, on a database in object storage mode. When the disk lacks a page that
   * the read needs, the read fails with `STORAGE_PAGE_ABSENT` and sends no request to the store. The option has no
   * effect on a write or on a database without the mode, whose every page is on disk. The default is `false`.
   */
  localPagesOnly?: boolean
}

/**
 * The settings of {@link DatabaseColumnQueries.queryWithColumns}: the read concern of {@link QueryOptions}, and the two limits that
 * stop the read before it holds more rows or bytes than the caller can take.
 *
 * @public
 */
export interface QueryWithColumnsOptions extends QueryOptions {
  /**
   * The most rows that the call returns, as a non-negative safe integer. Sirannon reads one row past it to learn
   * whether more rows exist, and sets `truncated` to `'rows'` when they do.
   */
  maxRows?: number
  /**
   * The most bytes of values that the call returns, as a non-negative safe integer. Every value counts 8 bytes, a TEXT
   * value also counts the bytes of its UTF-8 encoding, and a BLOB also counts its length. Sirannon stops before the
   * first row that would take the total past this limit, and sets `truncated` to `'bytes'`.
   */
  maxBytes?: number
}

/**
 * The two limits of {@link Transaction.queryWithColumns}, which stop the read before it holds more rows or bytes than
 * the caller can take. The time limit of the {@link Database.transaction} call governs how long the read can take.
 *
 * @public
 */
export type TransactionColumnReadOptions = Pick<QueryWithColumnsOptions, 'maxRows' | 'maxBytes'>

/**
 * What {@link DatabaseColumnQueries.queryWithColumns} returns: the details of each result column, and each row as an array of its
 * values in column order, so that two columns of the same name each keep their value.
 *
 * @public
 */
export interface QueryWithColumnsResult {
  /** One entry for each result column, in the order that the statement returns them. */
  columns: ColumnDetail[]
  /** One array for each row, holding the row's values in the order of `columns`. */
  rows: unknown[][]
  /** `'rows'` or `'bytes'` when that limit stopped the read before its last row, and `null` when it returned every row. */
  truncated: ReadTruncation | null
}

/** The result of a write statement such as INSERT, UPDATE, or DELETE.
 * @public
 */
export interface ExecuteResult {
  /** The number of rows that the statement inserted, updated, or deleted. */
  changes: number
  /** The row id that SQLite assigned to the last inserted row. */
  lastInsertRowId: number | bigint
}

/** The kind of change that a change event records.
 * @public
 */
export type ChangeOperation = 'insert' | 'update' | 'delete'

/** The event that Sirannon delivers when a row in a watched table changes.
 * @public
 */
export interface ChangeEvent<T = Record<string, unknown>> {
  /** Whether the change inserted, updated, or deleted the row. */
  type: ChangeOperation
  /** The table that contains the row. */
  table: string
  /** The row after the change; for a delete, this is an empty object and {@link ChangeEvent.oldRow} contains the previous row. */
  row: T
  /** The row before an update or a delete. */
  oldRow?: T
  /** The position of this change in the database's change log, which a subscriber resumes from. */
  seq: bigint
  /** The time when Sirannon recorded the change, in milliseconds since the Unix epoch. */
  timestamp: number
  /** The hybrid logical clock stamp that the writing node gave this change. */
  hlc?: string
  /** The identifier of the node that wrote the change. */
  origin?: string
  /** The primary key of the changed row, encoded as a string. */
  rowId?: string
  /** The identifier of the transaction that made this change. */
  txId?: string
  /** True on the last change of a transaction, so that a consumer can apply the whole transaction at once. */
  txEnd?: boolean
}

/** Builds a change subscription with an optional filter.
 * @public
 */
export interface SubscriptionBuilder {
  /**
   * Narrows the subscription to rows whose columns equal the given values.
   *
   * Sirannon delivers an update that moves a row into the matching set as an
   * insert with no `oldRow`, and an update that moves a row out of the set as a
   * delete with the old row and an empty `row`. It delivers an update that keeps
   * the row in the set unchanged, and no event for an update whose row is
   * outside the set both before and after. A synthesised event looks the same as
   * a real insert or delete, so read `type` as the row entering or leaving the
   * filter.
   */
  filter(conditions: Record<string, unknown>): SubscriptionBuilder
  /**
   * Starts the subscription and calls the callback for each matching change.
   *
   * Sirannon never awaits the promise that your callback returns, so two calls to
   * an asynchronous callback can overlap; chain the work onto one promise when
   * each change has to finish before the next one starts. Sirannon passes a throw
   * or a rejection from the callback to `options.onError`, and still delivers the
   * change to every other subscriber on this table.
   *
   * @typeParam T - The shape of the table's rows, which types `row` and `oldRow`.
   * @param callback - The function that Sirannon calls with each change that this subscription matches.
   * @param options - The subscription options, including `onError`, which Sirannon calls with a failure of the callback or of the change-log poll.
   * @returns A handle whose `unsubscribe` ends the subscription.
   */
  subscribe<T = Record<string, unknown>>(
    callback: (event: ChangeEvent<T>) => void,
    options?: SubscriptionOptions,
  ): Subscription
}

/** The failure reporter for a change subscription.
 * @public
 */
export interface SubscriptionOptions {
  /**
   * Sirannon calls this with the failure of a change callback, and with the
   * failure that stops the change-log poll after ten consecutive errors.
   * On a replica, Sirannon also reports a `CDC_ERROR` when this subscription
   * can hold changes that the replication group lacks, or can miss changes
   * that the group holds. Read the table again after that error, because the
   * subscription is open and delivers only later changes. Sirannon reports it
   * once the replica serves reads. The replica can refuse a read again while the
   * group changes its primary, so try a refused read until it succeeds. An app
   * without this reporter gets no signal to read again.
   * Sirannon discards anything that this reporter throws.
   */
  onError?: (error: Error) => void
}

/** The handle of an active subscription.
 * @public
 */
export interface Subscription {
  /** Ends the subscription, after which Sirannon delivers no further events to the callback. */
  unsubscribe(): void
}
