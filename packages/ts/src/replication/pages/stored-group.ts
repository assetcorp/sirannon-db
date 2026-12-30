import { StorageError } from '../../core/storage/errors.js'
import type {
  GroupRoot,
  GroupStorage,
  PinnedGroupRoot,
  StorageLeader,
  StorageMember,
} from '../../core/storage/group.js'
import { selectPageCommit, selectPageCommitRowids } from '../../core/system-catalog/page-commits-table.js'
import { hasInSyncMajority } from '../coordinator/group-rules.js'
import type { ReplicationGroupState } from '../coordinator/types.js'
import { reportEngineError } from '../engine/report-error.js'
import type { ReplicationAck } from '../types.js'
import type { Point } from './copy-log.js'
import type { PageGroup } from './group.js'
import { memberCopyEntry } from './member-copy.js'
import { PromotionPages } from './promotion-pages.js'
import { GroupStorageLeader } from './storage-leader.js'

const FIRST_RETRY_DELAY_MS = 1_000
const LONGEST_RETRY_DELAY_MS = 30_000

interface ReceivedRoot {
  term: bigint
  root: GroupRoot
}

/**
 * Connects the replication of one group to the object storage mode of its database on this node. The primary uploads,
 * and each replica either follows the roots of the primary or uploads under a separate name.
 *
 * @internal
 */
export class StoredGroup {
  private readonly storage: GroupStorage
  private readonly replicaPieces = new Map<string, number>()
  private readonly roots = new Map<string, ReceivedRoot>()
  private readonly separateLeader: StorageLeader
  private readonly promotionPages: PromotionPages
  private leader?: GroupStorageLeader
  private led?: StorageMember
  private adopted?: { member: StorageMember; piece: number }
  private removeListener?: () => void
  private busy = false
  private again = false
  private installing = false
  private entering?: GroupRoot
  private failures = 0
  private retryAt = 0

  /**
   * @param group - The group.
   */
  constructor(private readonly group: PageGroup) {
    this.storage = group.engine.database.groupStorage
    this.promotionPages = new PromotionPages(this.storage, group.engine.nodeId)
    this.separateLeader = {
      term: 1n,
      noteCommit: () => {},
      authorize: async () => {},
      contains: ({ commitId, sequence }) => group.history.contains(commitId, sequence),
      oldestRootInUse: () => Number.MAX_SAFE_INTEGER,
      announce: () => {},
    }
    group.transport.offerStorageName(this.storage.storeName)
  }

  private get state() {
    return this.group.engine.coordinatorState
  }

  private get primary(): string | undefined {
    return this.state?.currentPrimary?.nodeId
  }

  private get leadsGroup(): boolean {
    const { engine } = this.group
    return (
      engine.running &&
      engine.coordinatorAuthority &&
      this.primary === engine.nodeId &&
      engine.history.termStartTerm !== null &&
      engine.history.termStartTerm === this.state?.primaryTerm
    )
  }

  private sharesNameWith(peer: string): boolean {
    return this.nameSharedWith(peer) !== undefined
  }

  /**
   * Returns the name that this node and a peer both use in the object store.
   *
   * @param peer - The node ID of the peer.
   * @returns The name, or `undefined` when the two nodes share none.
   */
  nameSharedWith(peer: string): string | undefined {
    const { storeName } = this.storage
    return storeName !== null && this.group.transport.storageNames.get(peer) === storeName ? storeName : undefined
  }

  /**
   * Keeps the pieces of a root in the store for a replica that opens the root as its copy.
   *
   * @param peer - The node ID of the replica.
   * @param storageName - The name that the replica uses in the store.
   * @param keepFrom - Keeps every commit after a point of the history for the replica.
   * @returns The root, which the caller releases, or `null` when the replica needs a copy from this node.
   */
  async pinFor(peer: string, storageName: string, keepFrom: (point: Point) => void): Promise<PinnedGroupRoot | null> {
    if (!this.leadsGroup || this.storage.storeName !== storageName) return null
    const { history } = this.group
    const pinned = await this.storage.member?.pinForReplica({
      startsAt: ({ commitId }) => {
        const point = history.find(commitId)
        if (!point || point.sequence !== history.current?.sequence) return false
        keepFrom(point)
        return true
      },
      canConfirm: () => !!this.state && hasInSyncMajority(this.state),
      atCommit: () => {
        if (history.current) keepFrom(history.current)
      },
    })
    if (!pinned) return null
    this.replicaPieces.set(peer, pinned.root.piece)
    return pinned
  }

  /** The commits that the store describes, which the primary keeps in the history of the group. */
  get commitsInUse(): string[] {
    const own = this.storage.member?.root.commitId
    return [...(this.leader?.commitsInUse ?? []), ...(own ? [own] : [])]
  }

  /** Follows the changes of the database's storage options from this call. */
  start(): void {
    if (this.removeListener || !this.group.engine.running) return
    this.removeListener = this.storage.onChange(() => {
      this.group.transport.offerStorageName(this.storage.storeName)
      this.reconcile()
    })
    this.group.transport.offerStorageName(this.storage.storeName)
  }

  /** Ends the uploads of this node until the group chooses its primary. */
  cancel(): void {
    this.storage.member?.wait()
    this.leader = undefined
    this.led = undefined
    this.replicaPieces.clear()
    this.failures = this.retryAt = 0
  }

  /** Ends the uploads of this node, and ignores later changes of the storage options. */
  stop(): void {
    this.removeListener?.()
    this.removeListener = undefined
    this.cancel()
    this.roots.clear()
  }

  /**
   * Installs a copy of the database, and gives this node its place in the uploads of the group once the connections are
   * open again.
   *
   * @param install - Installs the copy.
   */
  async whileInstalling(install: () => Promise<void>): Promise<void> {
    this.installing = true
    try {
      await install()
    } finally {
      this.installing = false
      this.failures = this.retryAt = 0
      this.reconcile()
    }
  }

  /** Gives this node its place in the uploads of the group, and moves an ordinary file into the store. */
  reconcile(): void {
    if (this.storage.storeName === null) {
      this.leader = this.led = this.adopted = undefined
      return
    }
    this.assignRole()
    if (this.busy) {
      this.again = true
      return
    }
    if (this.installing || Date.now() < this.retryAt || !this.group.engine.running) return
    this.busy = true
    void this.advance()
      .then(() => (this.group.joined || this.leadsGroup ? this.promotionPages.keep() : undefined))
      .then(() => {
        this.failures = 0
      })
      .catch(error => {
        this.retryAt = Date.now() + Math.min(FIRST_RETRY_DELAY_MS * 2 ** this.failures++, LONGEST_RETRY_DELAY_MS)
        reportEngineError(this.group.engine, error, 'object-storage', true)
      })
      .finally(() => {
        this.busy = false
        if (!this.again) return
        this.again = false
        this.reconcile()
      })
  }

  private assignRole(): void {
    const { group, primary, state } = this
    const { member, storeName } = this.storage
    if (member === null || storeName === null || !state || primary === undefined) return
    const isPrimary = primary === group.engine.nodeId
    if (!group.active()) {
      if (state.pageUpgrade) return
      if (!isPrimary && this.sharesNameWith(primary)) member.follow()
      else member.uploadAlone(!isPrimary)
      return
    }
    if (isPrimary) {
      if (this.leadsGroup) this.lead(member, storeName, state.primaryTerm)
      return
    }
    if (!group.joined) return
    const nameOfPrimary = group.transport.storageNames.get(primary)
    if (nameOfPrimary === undefined || nameOfPrimary === storeName) member.follow()
    else member.uploadAlone(true, this.separateLeader)
  }

  private lead(member: StorageMember, storeName: string, term: bigint): void {
    if (this.leader?.term !== term || this.leader.name !== storeName || this.led !== member) {
      this.leader = new GroupStorageLeader(this.group, term, storeName, this.replicaPieces)
      this.led = member
    }
    member.lead(this.leader)
  }

  private async advance(): Promise<void> {
    const { group, primary, state, storage } = this
    if (!state || primary === undefined || state.pageUpgrade) return
    const isPrimary = primary === group.engine.nodeId
    if (!group.active()) return this.advanceWithoutPages(isPrimary, primary, state)
    if (isPrimary) {
      if (!this.leadsGroup) return
      if (storage.member === null) return this.enterAtNewestCommit(state.primaryTerm)
      for (const peer of group.transport.peers().keys()) this.leader?.sendNewest(peer)
      return
    }
    if (!group.joined) return
    const nameOfPrimary = group.transport.storageNames.get(primary)
    if (nameOfPrimary === undefined) return
    if (!this.sharesNameWith(primary)) {
      if (storage.member === null) await this.enterAtNewestCommit(this.separateLeader.term)
      return
    }
    const root = this.rootOf(primary, state.primaryTerm)
    if (root === undefined) return
    if (storage.member === null) await this.enterAt(root, primary)
    await this.adopt(root, primary)
  }

  private async enterAt(root: GroupRoot, primary: string): Promise<void> {
    this.entering = root
    try {
      await this.storage.enter({ root })
      this.entering = undefined
    } catch (error) {
      this.entering = undefined
      if (this.group.joined && this.primary === primary) await this.group.report(primary, true).catch(() => undefined)
      throw error
    }
  }

  private async advanceWithoutPages(isPrimary: boolean, primary: string, state: ReplicationGroupState): Promise<void> {
    if (!isPrimary && this.sharesNameWith(primary)) {
      throw new StorageError(
        'A group without page replication needs a separate name in the object store for each node',
        'STORAGE_UNSUPPORTED',
      )
    }
    if (this.storage.member === null) await this.storage.enter(memberCopyEntry(this.group.engine, state))
  }

  private async enterAtNewestCommit(term: bigint): Promise<void> {
    const { engine, history } = this.group
    const { current } = history
    if (current === undefined) return
    const { commitId, sequence } = current
    const order = (await selectPageCommitRowids(engine.writerConn, [commitId])).get(commitId)
    if (order === undefined) return
    await this.storage.enter({
      leader: { term, contains: this.separateLeader.contains },
      commit: { commitId, sequence, order },
    })
  }

  private rootOf(primary: string, term: bigint): GroupRoot | undefined {
    const received = this.roots.get(primary)
    return received?.term === term ? received.root : undefined
  }

  private async adopt(root: GroupRoot, primary: string): Promise<void> {
    const { group } = this
    const { member } = this.storage
    if (member === null || root.piece < member.root.piece) return
    if (this.adopted?.member === member && this.adopted.piece === root.piece) return
    if ((await selectPageCommit(group.engine.writerConn, root.commitId)) === null) return
    if (!(await member.adopt(root))) return
    this.adopted = { member, piece: root.piece }
    if (group.joined && this.primary === primary) await group.report(primary, true)
  }

  /**
   * Takes a root that a peer stores, which this node adopts when that peer is the primary of the same term.
   *
   * @param peer - The node ID of the peer.
   * @param term - The primary term in which the peer stores the root.
   * @param root - The root.
   */
  receiveRoot(peer: string, term: bigint, root: GroupRoot): void {
    this.roots.set(peer, { term, root })
    this.reconcile()
  }

  /**
   * Returns the piece whose root this node uses, which the primary needs before it deletes older pieces. A replica whose
   * file is outside the store needs only the root with which it will enter, so one that fails to enter keeps no older
   * piece in the store.
   *
   * @param peer - The node ID of the primary.
   * @returns The index of the piece, or `undefined` when this node shares no uploads with that peer or waits for a copy.
   */
  pieceInUse(peer: string): number | undefined {
    if (!this.sharesNameWith(peer)) return undefined
    const { member } = this.storage
    if (member !== null) return member.oldestPieceInUse
    if (this.installing || !this.group.joined) return undefined
    return (this.entering ?? this.roots.get(peer)?.root)?.piece
  }

  /**
   * Records the root that a replica uses, deletes the pieces that no replica needs, and sends the replica the newest
   * root.
   *
   * @param peer - The node ID of the replica.
   * @param ack - The report of the replica.
   */
  noteAck(peer: string, { nodeId, primaryTerm, storagePiece }: ReplicationAck): void {
    const { leader, replicaPieces } = this
    if (leader === undefined || primaryTerm !== leader.term || nodeId !== peer) return
    if (storagePiece !== undefined && replicaPieces.get(peer) !== storagePiece) {
      const before = leader.oldestRootInUse()
      replicaPieces.set(peer, storagePiece)
      const oldest = leader.oldestRootInUse()
      if (oldest !== null && oldest !== before) this.storage.member?.removeUnusedPieces()
    }
    leader.sendNewest(peer)
  }
}
