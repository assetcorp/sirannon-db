import { CommitUnavailable } from '../../core/storage/errors.js'
import type { GroupCommit, GroupRoot, StorageLeader } from '../../core/storage/group.js'
import { groupMemberIds } from '../coordinator/group-rules.js'
import { reportEngineError } from '../engine/report-error.js'
import type { Point } from './copy-log.js'
import type { PageGroup } from './group.js'

const LONGEST_REPLICA_WAIT_MS = 30_000

interface SentRoot {
  opening: string | undefined
  piece: number
}

/**
 * Gives the uploads of a group's primary the authority, the history, and the replicas of the group for one primary
 * term.
 *
 * @internal
 */
export class GroupStorageLeader implements StorageLeader {
  private noted?: Point
  private newest?: GroupRoot
  private readonly sent = new Map<string, SentRoot>()

  /**
   * @param group - The group.
   * @param term - The primary term of this node.
   * @param name - The name of the database in the object store.
   * @param replicaPieces - The piece whose root each replica uses, by node ID.
   */
  constructor(
    private readonly group: PageGroup,
    readonly term: bigint,
    readonly name: string,
    private readonly replicaPieces: ReadonlyMap<string, number>,
  ) {}

  /** The commits of the newest root and of the upload under way, which the history of the group keeps. */
  get commitsInUse(): string[] {
    return [this.newest, this.noted].flatMap(commit => (commit === undefined ? [] : [commit.commitId]))
  }

  noteCommit(): void {
    this.noted = this.group.history.current
  }

  private get isPrimary(): boolean {
    const { engine } = this.group
    return (
      engine.running &&
      engine.coordinatorAuthority &&
      !!engine.host?.liveLease &&
      engine.coordinatorState?.primaryTerm === this.term &&
      engine.history.termStartTerm === this.term
    )
  }

  private assertPrimary(): void {
    if (this.isPrimary) return
    throw new CommitUnavailable('This node lacks the authority of the primary, so its uploads wait')
  }

  async authorize(commit?: GroupCommit): Promise<void> {
    this.assertPrimary()
    if (commit === undefined) return
    const { noted } = this
    if (noted?.commitId !== commit.commitId) {
      throw new CommitUnavailable('The upload describes a commit from an earlier term of the group')
    }
    const { engine, history } = this.group
    const hasEnded = () => {
      const state = engine.coordinatorState
      return !this.isPrimary || state === null || history.enough(state, noted, false)
    }
    try {
      await engine.peerTracker.waitUntil(hasEnded, LONGEST_REPLICA_WAIT_MS, 'A replica lacks the commit of the upload')
    } catch (err) {
      throw new CommitUnavailable('The upload waits for the replicas to save its commit', err)
    }
    this.assertPrimary()
  }

  contains({ commitId, sequence }: GroupCommit): Promise<boolean> {
    return this.group.history.contains(commitId, sequence)
  }

  private sharesUploads(peer: string): boolean {
    return this.group.transport.storageNames.get(peer) === this.name
  }

  oldestRootInUse(): number | null {
    const { engine, transport } = this.group
    const state = engine.coordinatorState
    if (state === null) return null
    let oldest = Number.MAX_SAFE_INTEGER
    for (const id of groupMemberIds(state)) {
      if (id === engine.nodeId) continue
      if (transport.admitted(id)) {
        if (!this.sharesUploads(id)) continue
      } else if (!state.inSyncNodeIds.includes(id)) continue
      const piece = this.replicaPieces.get(id)
      if (piece === undefined) return null
      oldest = Math.min(oldest, piece)
    }
    return oldest
  }

  announce(root: GroupRoot): void {
    if (root.order < 1n) return
    this.newest = root
    for (const peer of this.group.transport.peers().keys()) this.sendNewest(peer)
  }

  /**
   * Sends the newest root to a replica that is yet to receive it over its connection.
   *
   * @param peer - The node ID of the replica.
   */
  sendNewest(peer: string): void {
    const sent = this.sent
    const { newest, group, term } = this
    const { transport, engine } = group
    if (newest === undefined || !this.sharesUploads(peer) || !transport.admitted(peer)) return
    const opening = transport.remoteIds.get(peer)
    const last = sent.get(peer)
    if (last?.opening === opening && last?.piece === newest.piece) return
    const next = { opening, piece: newest.piece }
    sent.set(peer, next)
    transport.sendRoot(peer, term, newest).catch(error => {
      if (sent.get(peer) === next) sent.delete(peer)
      reportEngineError(engine, error, 'send-storage-root', true)
    })
  }
}
