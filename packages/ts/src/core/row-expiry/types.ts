import type { ExpiryRuleRow } from '../system-catalog/expiry-rules-table.js'

/**
 * Turns on row expiry for every database that a registry opens. Get one from `rowExpiry()` in
 * `@delali/sirannon-db/row-expiry` and pass it to the `Sirannon` constructor; a bundle that never imports that entry
 * point carries none of the sweep code.
 *
 * @public
 */
export interface RowExpiry {
  /**
   * Starts sweeping one database, and returns the handle that stops it.
   *
   * @param target - The calls that read the database's rules and delete its expired rows.
   * @returns The handle that stops the sweeps.
   * @internal
   */
  start(target: ExpirySweepTarget): ExpirySweep
}

/**
 * Gives a sweep the calls that it makes on one database.
 *
 * @internal
 */
export interface ExpirySweepTarget {
  /** The database's ID. */
  readonly databaseId: string
  /** Returns the database's expiry rules. */
  readRules(): Promise<ExpiryRuleRow[]>
  /** Executes a read and returns its rows. */
  query<T>(sql: string, params: readonly unknown[]): Promise<T[]>
  /** Executes one batch of deletes, and returns the rows that it deleted, or `null` when this database may not sweep now, as on a replica. */
  deleteBatch(sql: string, params: readonly unknown[]): Promise<number | null>
}

/**
 * Stops the sweeps of one database.
 *
 * @internal
 */
export interface ExpirySweep {
  /** Stops the sweeps, and settles once a sweep under way has finished its batch. */
  stop(): Promise<void>
}
