import type { RegisteredReplicationEngines } from '../replication-engines.js'
import type { DatabaseChangeSignal } from './change-signal.js'

const FIRST_RETRY_DELAY_MS = 1_000
const LONGEST_RETRY_DELAY_MS = 30_000

/**
 * The notice that a database's subscriptions have to read their tables again. It waits until the node serves reads,
 * because a replica refuses every read between a full copy and its return to the group.
 *
 * @internal
 */
export class ResyncNotice {
  private pending = false
  private retryTimer: ReturnType<typeof setTimeout> | null = null
  private retryDelayMs = FIRST_RETRY_DELAY_MS

  /**
   * @param engines - The replication engines that decide whether this node serves reads.
   * @param signal - The change signal, which executes the check outside the writer context of its caller.
   * @param feedIsOpen - Returns whether the database reads its change log, which it does until it closes.
   * @param report - Reports the notice to every subscription.
   */
  constructor(
    private readonly engines: RegisteredReplicationEngines,
    private readonly signal: DatabaseChangeSignal,
    private readonly feedIsOpen: () => boolean,
    private readonly report: () => void,
  ) {}

  /** Records that the subscriptions have to read again. {@link ResyncNotice.deliver} reports it. */
  require(): void {
    this.pending = true
  }

  /**
   * Reports the notice once, if one is waiting and this node serves reads. When the node refuses the read or cannot
   * reach its coordinator, the notice repeats the check after 1 second, and doubles that wait up to 30 seconds.
   */
  deliver(): void {
    if (!this.pending) return
    const report = (): void => {
      if (!this.pending) return
      this.pending = false
      this.retryDelayMs = FIRST_RETRY_DELAY_MS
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
            .then(report, () => this.retryLater()),
      )
    }
  }

  private retryLater(): void {
    if (!this.pending || this.retryTimer !== null || !this.feedIsOpen()) return
    const timer = setTimeout(this.retry, this.retryDelayMs) as ReturnType<typeof setTimeout> & { unref?: () => void }
    timer.unref?.()
    this.retryTimer = timer
    this.retryDelayMs = Math.min(this.retryDelayMs * 2, LONGEST_RETRY_DELAY_MS)
  }

  private readonly retry = (): void => {
    this.retryTimer = null
    if (this.feedIsOpen()) this.deliver()
  }
}
