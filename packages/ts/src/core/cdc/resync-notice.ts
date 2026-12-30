import type { RegisteredReplicationEngines } from '../replication-engines.js'
import type { DatabaseChangeSignal } from './change-signal.js'

/**
 * The notice that a database's subscriptions have to read their tables again. It waits until the node serves reads,
 * because a replica refuses every read between a full copy and its return to the group.
 *
 * @internal
 */
export class ResyncNotice {
  private pending = false

  /**
   * @param engines - The replication engines that decide whether this node serves reads.
   * @param signal - The change signal, which executes the check outside the writer context of its caller.
   * @param report - Reports the notice to every subscription.
   */
  constructor(
    private readonly engines: RegisteredReplicationEngines,
    private readonly signal: DatabaseChangeSignal,
    private readonly report: () => void,
  ) {}

  /** Records that the subscriptions have to read again. {@link ResyncNotice.deliver} reports it. */
  require(): void {
    this.pending = true
  }

  /** Reports the notice once, if one is waiting and this node serves reads. A later call reports it otherwise. */
  deliver(): void {
    if (!this.pending) return
    const report = (): void => {
      if (!this.pending) return
      this.pending = false
      this.report()
    }
    const authorizeRead = this.engines.writes?.authorizeRead
    if (authorizeRead === undefined) report()
    else {
      const servesReadsAfterCoordinatorAnswers = () => authorizeRead('local')
      this.signal.detached(
        () =>
          void authorizeRead()
            .then(servesReadsAfterCoordinatorAnswers)
            .then(report, () => {}),
      )
    }
  }
}
