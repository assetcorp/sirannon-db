import type { WriteAdmission } from '../worker/gate.js'
import type { StoredDatabase } from './engine.js'

/**
 * Makes the storage checks of each write to one database, before the write and after it.
 *
 * @internal
 */
export class StoredWrites implements WriteAdmission {
  private replacing: Promise<void> | null = null

  /**
   * @param current - Returns the stored database, or `null` for an ordinary one.
   */
  constructor(private readonly current: () => StoredDatabase | null) {}

  admitWrite(): void {
    this.current()?.admitWrite()
  }

  async confirmWrite(onPrimary?: boolean): Promise<void> {
    for (;;) {
      while (this.replacing !== null) await this.replacing
      const current = this.current()
      try {
        await current?.confirmWrite(onPrimary)
        return
      } catch (err) {
        if (this.current() === current && this.replacing === null) throw err
      }
    }
  }

  /**
   * Replaces the files of the database. A write that waits for the store waits until the replacement ends, and then for
   * the uploads of the new files.
   *
   * @param replace - Replaces the files, and starts their uploads again.
   * @returns What `replace` returns.
   */
  async whileReplacing<T>(replace: () => Promise<T>): Promise<T> {
    const running = Promise.resolve().then(replace)
    this.replacing = running.then(
      () => undefined,
      () => undefined,
    )
    try {
      return await running
    } finally {
      this.replacing = null
    }
  }
}
