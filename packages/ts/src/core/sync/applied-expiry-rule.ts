import * as v from 'valibot'
import type { SQLiteConnection } from '../driver/types.js'
import { SirannonError } from '../errors.js'
import { EXPIRY_RULE_CHANGE_TABLE, insertExpiryChange } from '../system-catalog/changes-table.js'
import { deleteExpiryRule, upsertExpiryRule } from '../system-catalog/expiry-rules-table.js'
import { applyMigrationEntry } from './applied-migration.js'
import type { BatchApplierOptions } from './batch-applier-options.js'
import { BatchValidationError } from './errors.js'
import type { ReplicationChange } from './types.js'

const RULE_NAME_RE = /^\w+$/
const ruleEntry = v.strictObject({
  table: v.pipe(v.string(), v.regex(RULE_NAME_RE)),
  column: v.optional(v.pipe(v.string(), v.regex(RULE_NAME_RE))),
  unit: v.optional(v.picklist(['seconds', 'milliseconds'])),
})

/**
 * Returns whether a change carries a schema statement, a migration history entry, or an expiry rule, which no row
 * of a user table holds.
 *
 * @param operation - The change's operation.
 * @returns `true` for `ddl`, `migration`, and `expiry`.
 * @internal
 */
export function isMetadataChange(operation: ReplicationChange['operation']): boolean {
  return operation === 'ddl' || operation === 'migration' || operation === 'expiry'
}

/**
 * Throws when an applier may not apply a migration history entry or an expiry rule: a device changes neither, and a
 * replica without row expiry holds no rule.
 *
 * @param change - The change.
 * @param options - The applier's options.
 * @throws {@link BatchValidationError} for a device, and {@link SirannonError} with the code
 * `ROW_EXPIRY_NOT_LOADED` for an expiry rule on a replica without row expiry.
 * @internal
 */
export function assertMetadataChangeAllowed(change: ReplicationChange, options: BatchApplierOptions): void {
  if (change.operation !== 'migration' && change.operation !== 'expiry') return
  if (options.triggerGuards !== 'received') {
    throw new BatchValidationError(
      `A device cannot change ${change.operation === 'migration' ? 'migration history' : 'expiry rules'}`,
    )
  }
  if (change.operation === 'expiry' && options.rowExpiry !== true) {
    throw new SirannonError(
      'The primary sent an expiry rule, and this node opened its database without rowExpiry, so it could never delete the expired rows as primary; pass rowExpiry() to the Sirannon constructor on every node',
      'ROW_EXPIRY_NOT_LOADED',
    )
  }
}

/**
 * Applies a migration history entry or an expiry rule from a peer, inside the apply transaction, and records it in
 * the change log.
 *
 * @param tx - The writer connection, inside the apply transaction.
 * @param changesTable - The change log table.
 * @param change - The change.
 * @param source - The node that sent the change.
 * @param options - The applier's options.
 * @returns A promise that settles once the entry or the rule is in place.
 * @internal
 */
export async function applyMetadataChange(
  tx: SQLiteConnection,
  changesTable: string,
  change: ReplicationChange,
  source: string,
  options: BatchApplierOptions,
): Promise<void> {
  assertMetadataChangeAllowed(change, options)
  if (change.operation === 'migration') return applyMigrationEntry(tx, changesTable, change, source)
  const parsed = v.safeParse(ruleEntry, change.newData)
  const entry = parsed.success ? parsed.output : null
  if (
    change.table !== EXPIRY_RULE_CHANGE_TABLE ||
    entry === null ||
    (entry.column === undefined) !== (entry.unit === undefined)
  ) {
    throw new BatchValidationError('Invalid replicated expiry rule')
  }
  if (entry.column !== undefined && entry.unit !== undefined) {
    await upsertExpiryRule(tx, { table: entry.table, column: entry.column, unit: entry.unit })
  } else await deleteExpiryRule(tx, entry.table)
  await insertExpiryChange(tx, changesTable, entry, { nodeId: source, txId: change.txId, hlc: change.hlc })
}
