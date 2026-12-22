const MAX_TIMER_DELAY_MS = 2_147_483_647
const TURN_SHARE = 2

let nextTurnAt = 0

/**
 * Calls a function after a delay, on a timer that lets the process exit first.
 *
 * @param callback - The function to call.
 * @param delayMs - The delay in milliseconds, which the timer cuts to the longest that a runtime accepts, so a caller
 * with a longer wait has to check the time when the function runs.
 * @returns The timer, for `clearTimeout`.
 * @internal
 */
export function startBackgroundTimer(callback: () => void, delayMs: number): ReturnType<typeof setTimeout> {
  const delay = Math.min(MAX_TIMER_DELAY_MS, Math.max(0, delayMs))
  const timer = setTimeout(callback, delay) as ReturnType<typeof setTimeout> & { unref?: () => void }
  timer.unref?.()
  return timer
}

/**
 * Reserves a turn for one step of background work, so that the steps of every database in the process together take
 * about half of the time and leave the other half to the application. After a step that took longer than its estimate,
 * or that started late, the next step waits for at least as long as that step took.
 *
 * @param estimateMs - How long the step will take, in milliseconds.
 * @returns How long to wait before the step starts, and the call to make as soon as the step ends, with the time that
 * the step took.
 * @internal
 */
export function reserveTurn(estimateMs: number): { waitMs: number; finished: (elapsedMs: number) => void } {
  const now = performance.now()
  const startsAt = Math.max(now, nextTurnAt)
  nextTurnAt = startsAt + estimateMs * TURN_SHARE
  return {
    waitMs: startsAt - now,
    finished: elapsedMs => {
      const corrected = nextTurnAt + (elapsedMs - estimateMs) * TURN_SHARE
      nextTurnAt = Math.max(corrected, performance.now() + elapsedMs)
    },
  }
}

/**
 * Waits between the steps of one piece of background work, and ends every wait at once when the owner stops.
 *
 * @internal
 */
export class BackgroundPauses {
  private readonly waiting = new Set<() => void>()
  private ended = false

  /**
   * Waits for a delay, or until {@link BackgroundPauses.end}.
   *
   * @param delayMs - The delay in milliseconds, where zero or less returns at once.
   * @returns A promise that settles once the wait is over.
   */
  wait(delayMs: number): Promise<void> {
    if (this.ended || delayMs <= 0) return Promise.resolve()
    return new Promise(resolve => {
      const finish = (): void => {
        clearTimeout(timer)
        this.waiting.delete(finish)
        resolve()
      }
      const timer = startBackgroundTimer(finish, delayMs)
      this.waiting.add(finish)
    })
  }

  /** Ends every wait under way and every later one. */
  end(): void {
    this.ended = true
    for (const finish of [...this.waiting]) finish()
  }
}
