import type { SQLiteConnection } from '../../core/driver/types.js'
import { selectMetaValue } from '../../core/system-catalog/meta-table.js'
import {
  type PageCommitHold,
  selectPageCommitHolds,
  upsertPageCommitHolds,
} from '../../core/system-catalog/page-commit-holds-meta.js'
import { deletePageCommits, selectPageCommitRowids } from '../../core/system-catalog/page-commits-table.js'
import { groupMemberIds } from '../coordinator/group-rules.js'
import type { ReplicationGroupState } from '../coordinator/types.js'
import { reportEngineError } from '../engine/report-error.js'
import { commitHooks } from '../node/pooled-writer.js'
import { PAGE_BASE } from './base.js'
import type { PageGroup } from './group.js'

const PAGE_COMMITS_BETWEEN_TRIMS = 1_000
const PAGE_COMMITS_DELETED_PER_TRIM = 10_000

interface Position {
  lowId: string
  highId: string | null
}

function byStart(a: [bigint, bigint], b: [bigint, bigint]) {
  if (a[0] === b[0]) return 0
  return a[0] < b[0] ? -1 : 1
}

/**
 * Deletes the page commits that no group member can name any more, in a replicated commit on the primary, so that
 * every file keeps the same pages and the history stays bounded however many commits the group makes.
 * @internal
 */
export class CommitRetention {
  private readonly installs = new Map<string, string>()
  private readonly positions = new Map<string, Position>()
  private activation?: string
  private nextOrder = PAGE_COMMITS_BETWEEN_TRIMS
  private running = false

  constructor(private readonly group: PageGroup) {}

  noteInstall(nodeId: string, commitId: string) {
    this.installs.set(nodeId, commitId)
  }

  clear() {
    this.installs.clear()
    this.positions.clear()
    this.activation = undefined
    this.nextOrder = PAGE_COMMITS_BETWEEN_TRIMS
  }

  schedule() {
    const { engine, history } = this.group
    const current = history.current
    if (!current) return
    this.activation ??= current.commitId
    this.observe()
    if (this.running || (!this.installs.size && current.order < this.nextOrder)) return
    this.running = true
    const epoch = this.group.epoch
    void this.trim(epoch)
      .catch(error => {
        if (epoch === this.group.epoch) reportEngineError(engine, error, 'trim-page-commits', true)
      })
      .finally(() => {
        this.running = false
      })
  }

  private observe() {
    const { peers, current } = this.group.history
    for (const [id, peer] of peers) {
      if (peer.snapshot && !peer.credited) continue
      const lowId = (peer.credited ?? peer.offered).commitId
      const seen = this.positions.get(id)
      if (seen?.highId !== null || seen.lowId !== lowId) this.positions.set(id, { lowId, highId: null })
    }
    if (!current) return
    for (const [id, position] of this.positions) {
      const peer = peers.get(id)
      if (position.highId === null && (!peer || (peer.snapshot && !peer.credited))) position.highId = current.commitId
    }
  }

  private async trim(epoch: Int32Array) {
    const { engine, history } = this.group
    for (;;) {
      const state = engine.coordinatorState
      if (
        epoch !== this.group.epoch ||
        !state ||
        state.currentPrimary?.nodeId !== engine.nodeId ||
        engine.history.termStartTerm !== state.primaryTerm ||
        !commitHooks.has(engine.writerConn)
      )
        return
      const installs = new Map(this.installs)
      const deleted = await engine.writerConn.transaction(tx => this.flush(tx, state, installs))
      for (const [id, commitId] of installs) if (this.installs.get(id) === commitId) this.installs.delete(id)
      const full = deleted >= PAGE_COMMITS_DELETED_PER_TRIM
      this.nextOrder = (history.current?.order ?? 0) + (full ? 0 : PAGE_COMMITS_BETWEEN_TRIMS)
      if (!full) return
    }
  }

  private async flush(tx: SQLiteConnection, state: ReplicationGroupState, installs: ReadonlyMap<string, string>) {
    this.observe()
    const { origin, current } = this.group.history
    const activation = this.activation ?? current?.commitId
    const stored = await selectPageCommitHolds(tx)
    const updated = new Map<string, PageCommitHold>()
    for (const id of groupMemberIds(state)) {
      const hold = { ...(stored.get(id) ?? { installId: null, lowId: null, highId: null }) }
      const position = this.positions.get(id)
      if (position) Object.assign(hold, position)
      else if (hold.lowId && !hold.highId && activation) hold.highId = activation
      hold.installId = installs.get(id) ?? hold.installId
      if (hold.installId || hold.lowId) updated.set(id, hold)
    }
    await upsertPageCommitHolds(tx, updated)
    if (!origin) return 0
    const holds = [...updated.values()]
    const base = await selectMetaValue(tx, PAGE_BASE)
    const singles = [
      base,
      state.durabilityCommitId,
      ...this.group.storage.commitsInUse,
      ...holds.map(hold => hold.installId),
    ].filter((id): id is string => !!id)
    const ids = [origin.commitId, ...singles, ...holds.flatMap(hold => [hold.lowId ?? '', hold.highId ?? ''])]
    const rowids = await selectPageCommitRowids(tx, [...new Set(ids.filter(id => id))])
    const floor = rowids.get(origin.commitId)
    if (floor === undefined) return 0
    const kept: [bigint, bigint][] = []
    for (const id of singles) {
      const rowid = rowids.get(id)
      if (rowid !== undefined) kept.push([rowid, rowid])
    }
    for (const hold of holds) {
      if (!hold.lowId) continue
      const high = hold.highId ? (rowids.get(hold.highId) ?? floor) : floor
      const low = rowids.get(hold.lowId) ?? high
      kept.push(low <= high ? [low, high] : [high, low])
    }
    return this.deleteBefore(tx, floor, kept.sort(byStart))
  }

  private async deleteBefore(tx: SQLiteConnection, floor: bigint, kept: readonly [bigint, bigint][]) {
    let from = 0n
    let deleted = 0
    for (const [low, high] of kept) {
      if (from >= floor || deleted >= PAGE_COMMITS_DELETED_PER_TRIM) return deleted
      if (low > from)
        deleted += await deletePageCommits(tx, from, low < floor ? low : floor, PAGE_COMMITS_DELETED_PER_TRIM - deleted)
      if (high >= from) from = high + 1n
    }
    if (from < floor && deleted < PAGE_COMMITS_DELETED_PER_TRIM)
      deleted += await deletePageCommits(tx, from, floor, PAGE_COMMITS_DELETED_PER_TRIM - deleted)
    return deleted
  }
}
