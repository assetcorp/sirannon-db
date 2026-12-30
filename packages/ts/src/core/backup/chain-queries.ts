import { SirannonError } from '../errors.js'
import type { BackupChain, BackupChainBase, BackupChainChange, BackupChainRecord } from './chain.js'

/** The records that one restore reads, and the moment that the restored database reflects.
 * @public
 */
export interface BackupRestorePlan {
  /** The chain that the restore reads from. */
  chainId: string
  /** The full copy to start from. */
  base: BackupChainBase
  /** The change pieces to apply on top of it, oldest first. */
  changes: BackupChainChange[]
  /**
   * The moment, in epoch milliseconds, that the restored database reflects.
   * It is the capture time of the last change piece in the plan, or the finish
   * time of the full copy where the plan holds no change piece, so it falls at
   * or before the moment that you ask for.
   */
  restoresTo: number
}

/** The earliest moment that a restore must still reach.
 * @public
 */
export interface BackupSafeToDeleteOptions {
  /**
   * The earliest moment, in epoch milliseconds, that a restore must still
   * reach. When you leave it out, the answer lists only the records that no
   * restore can use.
   */
  restorableFrom?: number
}

function chainError(message: string): SirannonError {
  return new SirannonError(message, 'BACKUP_CHAIN_BROKEN')
}

function firstMissingSequence(changes: readonly BackupChainChange[]): number | undefined {
  for (let expected = 1; expected <= changes.length; expected++) {
    if (changes[expected - 1]?.sequence !== expected) return expected
  }
  return undefined
}

type UsableChain = BackupChain & { base: BackupChainBase }

function isUsable(chain: BackupChain): chain is UsableChain {
  return chain.base !== undefined
}

function newestWrites({ base, changes }: UsableChain, moment: number): number {
  return changes.reduce(
    (newest, { capturedAt }) => (capturedAt <= moment ? Math.max(newest, capturedAt) : newest),
    base.finishedAt,
  )
}

function changesUpTo({ changes }: UsableChain, moment: number): BackupChainChange[] {
  return changes.filter(({ capturedAt }) => capturedAt <= moment)
}

function hasGapUpTo(chain: UsableChain, moment: number): boolean {
  return firstMissingSequence(changesUpTo(chain, moment)) !== undefined
}

function isWholeAtEveryMoment(chain: UsableChain): boolean {
  const { changes } = chain
  const isInOrder = changes.every(({ capturedAt }, i) => capturedAt >= (changes[i - 1]?.capturedAt ?? capturedAt))
  return isInOrder && firstMissingSequence(changes) === undefined
}

function chainFor(chains: readonly UsableChain[], moment: number): UsableChain | undefined {
  const ranked = chains
    .filter(({ base }) => base.finishedAt <= moment)
    .sort(
      (left, right) =>
        (right.base.term ?? 0) - (left.base.term ?? 0) ||
        newestWrites(right, moment) - newestWrites(left, moment) ||
        right.base.finishedAt - left.base.finishedAt,
    )
  const [newest] = ranked
  if (newest === undefined) return undefined
  const sameTerm = ranked.filter(({ base }) => (base.term ?? 0) === (newest.base.term ?? 0))
  const wholeAt = sameTerm.findIndex(chain => !hasGapUpTo(chain, moment))
  const whole = sameTerm[wholeAt]
  if (whole === undefined) return newest
  const startsAfterBroken = sameTerm.slice(0, wholeAt).every(({ base }) => base.finishedAt < whole.base.finishedAt)
  return startsAfterBroken ? whole : newest
}

/**
 * Returns what a restore to a given moment reads, which is one full copy and
 * every change piece of its chain that Sirannon captured up to that moment.
 * Among the full copies that finished at or before that moment, Sirannon takes
 * the one with the highest term, and a full copy without a term ranks below
 * every full copy with one. Several chains can share that term, because two
 * nodes of a group can each start a chain while the backups move from one node
 * to the other. Among those chains, Sirannon takes the one with the newest
 * record up to that moment. When that chain has a gap, Sirannon takes the next
 * chain without one, provided that its full copy finishes after the full copy
 * of each chain that it passes over. Otherwise the plan fails, because a
 * restore from an older full copy can lack writes that the broken chain holds.
 *
 * The plan also states the moment that the restored database reflects, which
 * is the capture time of its last piece. Each change piece holds every write
 * from one capture interval, so a restore stops at a piece boundary, which can
 * fall before the exact millisecond that you name.
 *
 * This throws `BACKUP_CHAIN_BROKEN` where no full copy finished at or before
 * the moment. It throws the same code, with the sequence number of the missing
 * piece, where the chain that Sirannon takes has a gap before that moment,
 * since a restore that stops at the gap loses every write after it.
 *
 * @param chains - The chains at a destination, as {@link readBackupChains} returns them.
 * @param moment - The moment to restore to, in epoch milliseconds.
 * @returns The full copy, the change pieces to apply, and the moment that the restored database reflects.
 *
 * @public
 */
export function planBackupRestore(chains: readonly BackupChain[], moment: number): BackupRestorePlan {
  const usable = chains.filter(isUsable)
  const chain = chainFor(usable, moment)
  if (!chain) {
    const earliest = usable.map(candidate => candidate.base.finishedAt).sort((left, right) => left - right)[0]
    throw chainError(
      earliest === undefined
        ? 'The destination holds no full copy, so no moment can be restored'
        : `The destination holds no full copy finished at or before ${new Date(moment).toISOString()}; the earliest moment it can restore is ${new Date(earliest).toISOString()}`,
    )
  }

  const changes = changesUpTo(chain, moment)
  const missing = firstMissingSequence(changes)
  if (missing !== undefined) {
    throw chainError(
      `Chain '${chain.chainId}' is missing change piece ${missing}, so it cannot be applied past piece ${missing - 1}`,
    )
  }

  const last = changes[changes.length - 1]
  return {
    chainId: chain.chainId,
    base: chain.base,
    changes,
    restoresTo: last ? last.capturedAt : chain.base.finishedAt,
  }
}

/**
 * Returns the backup records that no restore needs any longer, so that you can
 * delete them from the destination yourself.
 *
 * The list always includes the change pieces of a chain whose full copy is
 * gone, and every change piece after a gap in a chain, since a restore can
 * replay nothing past the gap. When you pass `restorableFrom`, the list also
 * includes every chain that no restore to that moment or a later one can read,
 * which is each chain of a lower term than the one that a restore to that
 * moment selects, and each chain of the same term without a newer record. When
 * the selected chain has a gap, the list leaves out each chain of the same term
 * that has no gap up to that moment and whose full copy finishes later, because
 * a restore to a later moment can read it.
 *
 * @param chains - The chains at a destination, as {@link readBackupChains} returns them.
 * @param options - The earliest moment that a restore must still reach.
 * @returns The records that you can delete, oldest chain first.
 *
 * @public
 */
export function backupPiecesSafeToDelete(
  chains: readonly BackupChain[],
  options?: BackupSafeToDeleteOptions,
): BackupChainRecord[] {
  const restorableFrom = options?.restorableFrom
  const kept = restorableFrom === undefined ? undefined : chainFor(chains.filter(isUsable), restorableFrom)
  const isSuperseded = (chain: UsableChain): boolean => {
    if (kept === undefined || restorableFrom === undefined || chain === kept) return false
    const termsAhead = (kept.base.term ?? 0) - (chain.base.term ?? 0)
    if (termsAhead !== 0) return termsAhead > 0
    const canTakeOver = chain.base.finishedAt > kept.base.finishedAt && !hasGapUpTo(chain, restorableFrom)
    if (canTakeOver && !isWholeAtEveryMoment(kept)) return false
    return newestWrites(chain, Number.POSITIVE_INFINITY) <= newestWrites(kept, restorableFrom)
  }

  const oldestFirst = [...chains].sort((left, right) => left.startedAt - right.startedAt)
  const deletable: BackupChainRecord[] = []

  for (const chain of oldestFirst) {
    if (!isUsable(chain)) {
      deletable.push(...chain.changes)
      continue
    }
    if (isSuperseded(chain)) {
      deletable.push(chain.base, ...chain.changes)
      continue
    }
    const missing = firstMissingSequence(chain.changes)
    if (missing !== undefined) {
      deletable.push(...chain.changes.filter(change => change.sequence > missing))
    }
  }

  return deletable
}
