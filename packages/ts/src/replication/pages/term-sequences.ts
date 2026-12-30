import { randomInt } from 'node:crypto'
import { SKIPPED_SEQUENCES_PER_TERM } from '../../core/cdc/change-log-gaps.js'
import type { SQLiteConnection } from '../../core/driver/types.js'
import { CHANGES_TABLE } from '../../core/internal-tables.js'
import { selectChangeLogTerm, upsertChangeLogTerm } from '../../core/system-catalog/change-log-gaps-meta.js'
import { selectSeqBeforeOldestChange } from '../../core/system-catalog/changes-retention.js'
import { selectMaxAssignedChangeSeq, upsertMaxAssignedChangeSeq } from '../../core/system-catalog/changes-table.js'
import { selectMetaValue } from '../../core/system-catalog/meta-table.js'
import type { ReplicationGroupState } from '../coordinator/types.js'
import { FIRST_PRIMARY_TERM } from '../engine/constants.js'
import { PAGE_BASE } from './base.js'

const RANDOM_SKIP_LIMIT = 2 ** 28

/**
 * Gives a new primary term sequences that no earlier primary can hold, before the term's first change takes one.
 *
 * A former primary can send subscribers changes that the group does not hold. The new primary therefore skips one block
 * of sequences for each term since the last one in its file, which covers the terms whose changes it never receives.
 * It adds a random count to the block, because a coordinator that an operator restores from a backup can issue the same
 * term twice. The file records the skipped range, so that every copy can find a subscriber whose cursor lies in it.
 *
 * @param tx - The transaction of the term's first commit, before the caller's statements.
 * @param state - The group state in which this node is the primary.
 * @param floor - The previous durability point, below which the group assigns no sequence again.
 * @returns A promise that settles once the transaction holds the new range, or at once when the file records this term.
 * @internal
 */
export async function startTermSequences(
  tx: SQLiteConnection,
  state: ReplicationGroupState,
  floor: bigint,
): Promise<void> {
  const term = state.primaryTerm
  const group = `${state.storeId}/${(await selectMetaValue(tx, PAGE_BASE)) ?? ''}`
  const recorded = await selectChangeLogTerm(tx)
  if (recorded?.term === term && recorded.group === group) return
  if (recorded === null && term === FIRST_PRIMARY_TERM) return upsertChangeLogTerm(tx, { term, group, gaps: [] })

  const after = await selectMaxAssignedChangeSeq(tx)
  const lastTerm = recorded?.term ?? FIRST_PRIMARY_TERM
  const terms = term > lastTerm ? term - lastTerm : 1n
  const start = after > floor ? after : floor
  const through = start + terms * SKIPPED_SEQUENCES_PER_TERM + BigInt(randomInt(RANDOM_SKIP_LIMIT))
  const gaps = recorded?.gaps ?? []
  let highestDeleted = await selectSeqBeforeOldestChange(tx, CHANGES_TABLE)
  for (const gap of [...gaps].reverse()) if (gap.through === highestDeleted) highestDeleted = gap.after
  const retained = gaps.filter(gap => gap.through >= highestDeleted)
  await upsertMaxAssignedChangeSeq(tx, through)
  await upsertChangeLogTerm(tx, { term, group, gaps: [...retained, { after, through }] })
}
