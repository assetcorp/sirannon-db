import { createHash } from 'node:crypto'
import * as v from 'valibot'
import type { SQLiteConnection } from '../../core/driver/types.js'
import { SirannonError } from '../../core/errors.js'
import {
  deleteExpiryRules,
  type ExpiryRuleRow,
  selectExpiryRules,
  upsertExpiryRule,
} from '../../core/system-catalog/expiry-rules-table.js'
import { ROW_EXPIRY_FEATURE_LEVEL } from '../coordinator/group-rules.js'
import { SyncError } from '../errors.js'
import type { SyncBatch, SyncTableManifest } from '../types.js'
import type { ReplicationEngine } from './engine.js'
import type { ActiveSyncSession } from './internal-types.js'
import { copyPageChecksum } from './sync-migrations.js'
import { advanceStreamDigest, matchesStreamDigest, type TableStreamDigest } from './sync-verification.js'

export const EXPIRY_RULES_COPY_PAGE = '__expiry_rules__'
const RULE_NAME_RE = /^\w+$/
const rule = v.strictObject({
  table: v.pipe(v.string(), v.regex(RULE_NAME_RE)),
  column: v.pipe(v.string(), v.regex(RULE_NAME_RE)),
  unit: v.picklist(['seconds', 'milliseconds']),
})

function ruleKeysHash(rows: readonly ExpiryRuleRow[]): string {
  const keys = createHash('sha256')
  for (const row of rows) keys.update(row.table.toLowerCase())
  return keys.digest('hex')
}

/**
 * Sends a joiner the expiry rules of the snapshot as one copy page. In coordinator mode the page follows the
 * migration history from feature level 5, for a joiner whose live session registers that level. In static mode the
 * page follows the schema whenever the snapshot holds a rule.
 *
 * @param engine - The source's engine.
 * @param session - The sync session, whose read connection holds the snapshot.
 * @param send - Sends one page, and returns `false` when the joiner refused it.
 * @returns The page's manifest, or `undefined` when the source sends no page.
 * @internal
 */
export async function sendExpiryRules(
  engine: ReplicationEngine,
  session: ActiveSyncSession,
  send: (page: SyncBatch) => Promise<boolean>,
): Promise<SyncTableManifest | undefined> {
  const coordinated = engine.isCoordinatorMode()
  if (coordinated && (engine.coordinatorState?.featureLevel ?? 0) < ROW_EXPIRY_FEATURE_LEVEL) return
  const peer = engine.host?.records?.sessions.get(session.joinerNodeId)
  if (coordinated && (peer?.featureLevel ?? 1) < ROW_EXPIRY_FEATURE_LEVEL) return
  const rows = await selectExpiryRules(session.readConn)
  if (!coordinated && rows.length === 0) return
  const checksum = copyPageChecksum(rows)
  const page = { requestId: session.requestId, table: EXPIRY_RULES_COPY_PAGE, batchIndex: 0, checksum }
  if (session.aborted || !(await send({ ...page, rows: rows.map(row => ({ ...row })), isLastBatchForTable: true })))
    return
  const digest = advanceStreamDigest(undefined, checksum, rows.length)
  return {
    table: EXPIRY_RULES_COPY_PAGE,
    rowCount: rows.length,
    pkHash: ruleKeysHash(rows),
    batchDigest: digest.digest,
  }
}

/**
 * Holds the expiry rules that a joiner received in its first sync until the copy completes.
 *
 * @internal
 */
export class ExpiryRulesCopy {
  private rules: ExpiryRuleRow[] = []
  private digest?: TableStreamDigest
  complete = false

  /**
   * @param rowExpiry - Whether the joiner's registry has row expiry, without which the copy fails when it holds a rule.
   * @param required - Whether the source must send the page, which holds in coordinator mode; a static-mode source
   * sends it only when the snapshot holds a rule.
   */
  constructor(
    private readonly rowExpiry: boolean,
    private readonly required: boolean,
  ) {}

  /**
   * Checks and keeps the rules of the one copy page.
   *
   * @param batch - The page.
   * @throws {@link SyncError} for a second page, a checksum mismatch, or an invalid rule.
   */
  stage(batch: SyncBatch): void {
    if (this.complete || !batch.isLastBatchForTable || batch.checksum !== copyPageChecksum(batch.rows))
      throw new SyncError('Invalid expiry rules page')
    const rules: ExpiryRuleRow[] = []
    for (const row of batch.rows) {
      const parsed = v.safeParse(rule, row)
      if (!parsed.success) throw new SyncError('Invalid expiry rule in the copy')
      rules.push(parsed.output)
    }
    this.rules = rules
    this.digest = advanceStreamDigest(undefined, batch.checksum, rules.length)
    this.complete = true
  }

  /**
   * Returns whether the rules match the manifest that the source sent with the copy.
   *
   * @param manifest - The manifest of the expiry rules page.
   * @returns `true` when the page arrived and matches, or when an optional page and its manifest are both absent.
   */
  matches(manifest: SyncTableManifest | undefined): boolean {
    if (!this.required && !this.complete && manifest === undefined) return true
    return (
      this.complete &&
      manifest !== undefined &&
      matchesStreamDigest(manifest, this.digest) &&
      manifest.pkHash === ruleKeysHash(this.rules)
    )
  }

  /**
   * Replaces the joiner's rules with the copied rules, inside the transaction that completes the copy.
   *
   * @param tx - The writer connection, inside that transaction.
   * @returns A promise that settles once the rules are in place.
   * @throws {@link SirannonError} with the code `ROW_EXPIRY_NOT_LOADED` when the copy holds a rule and the joiner's
   * registry has no row expiry.
   */
  async install(tx: SQLiteConnection): Promise<void> {
    if (this.rules.length > 0 && !this.rowExpiry) {
      throw new SirannonError(
        'The copy holds expiry rules, and this node opened its database without rowExpiry, so it could never delete the expired rows as primary; pass rowExpiry() to the Sirannon constructor on every node',
        'ROW_EXPIRY_NOT_LOADED',
      )
    }
    await deleteExpiryRules(tx)
    for (const copied of this.rules) await upsertExpiryRule(tx, copied)
  }
}
