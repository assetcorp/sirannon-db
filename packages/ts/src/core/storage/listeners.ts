/**
 * The functions that wait for one kind of event.
 *
 * @internal
 */
export class Listeners {
  private readonly listeners = new Set<() => void>()

  /**
   * Registers a function to call after each event.
   *
   * @param listener - The function to call.
   * @returns A function that removes the registration.
   */
  readonly add = (listener: () => void): (() => void) => {
    this.listeners.add(listener)
    return () => {
      this.listeners.delete(listener)
    }
  }

  /** Calls every registered function. */
  readonly notify = (): void => {
    for (const listener of [...this.listeners]) listener()
  }
}
