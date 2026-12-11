import type { RowExpiry } from '../core/row-expiry/types.js'
import { ExpirySweeper } from './sweeper.js'

export type { RowExpiry } from '../core/row-expiry/types.js'

/**
 * Returns the row expiry to pass as `rowExpiry` to the `Sirannon` constructor. With it, Sirannon stores the rule that
 * `PRAGMA sirannon_expire_rows = 'sessions(expires_at, milliseconds)'` declares in a migration, and the primary of
 * each database, or a database outside any replication group, deletes each row once the time in its expiry column
 * passes. The primary deletes 1,000 rows per transaction, takes one batch from each table in turn until no expired
 * row remains, and starts a sweep within 60 seconds of the earliest expiry time. In a replication group with a
 * coordinator, it waits until every copy in the in-sync set holds a batch before it deletes the next one.
 *
 * An expired row remains readable until a sweep deletes it, so filter on the expiry column where a query needs an
 * exact cut-off. Leave `rowExpiry` out on a device, which receives the deletes from its server.
 *
 * @returns The row expiry.
 * @public
 */
export function rowExpiry(): RowExpiry {
  return { start: target => new ExpirySweeper(target) }
}
