import type { SQLiteConnection } from '../core/driver/types.js'
import { SirannonError } from '../core/errors.js'

/**
 * Keeps the frames of the write-ahead log for a continuous backup while uploads copy them into the database file. SQLite
 * writes over the log only when no reader uses it, so the guard holds a read transaction from the first upload after a
 * capture until the next capture.
 *
 * @internal
 */
export class LogGuard {
  private reader: SQLiteConnection | null = null
  private holding = false
  private failure: unknown = null
  private moves = 0

  /** @param open - Opens a separate reader of the database. */
  constructor(private readonly open: () => Promise<SQLiteConnection>) {}

  /** A number that changes with each start and each end of a read transaction. */
  get turn(): number {
    return this.moves
  }

  /** Opens the reader before the caller holds the writer. */
  async prepare(): Promise<void> {
    this.reader ??= await this.open()
  }

  /**
   * Moves the read transaction to the newest commit. The caller holds the writer, and the log holds at least one frame
   * that the database file lacks, so SQLite cannot start the log again between the two transactions.
   *
   * @returns The new turn.
   */
  async advance(): Promise<number> {
    if (this.holding) await this.end().catch(err => this.noteLoss(err))
    await this.prepare()
    try {
      const { reader } = this
      await reader?.exec('BEGIN')
      await (await reader?.prepare('PRAGMA page_count'))?.get()
    } catch (err) {
      await this.close()
      throw err
    }
    this.holding = true
    return ++this.moves
  }

  private async end(): Promise<void> {
    this.holding = false
    this.moves++
    await this.reader?.exec('COMMIT')
  }

  private async noteLoss(err: unknown): Promise<void> {
    this.failure ??= err
    await this.close()
  }

  /**
   * Confirms that the guard keeps every frame that follows the last capture. The caller holds the writer.
   *
   * @throws A `SirannonError` with `BACKUP_LOG_REWOUND` after the reader stops before the capture.
   */
  async confirm(): Promise<void> {
    if (this.holding) {
      try {
        await (await this.reader?.prepare('SELECT 1'))?.get()
      } catch (err) {
        await this.noteLoss(err)
      }
    }
    const failure = this.failure
    if (failure === null) return
    this.failure = null
    throw new SirannonError(
      `The reader that keeps the write-ahead log for the backup stops before the capture, so the log can lack writes: ${failure instanceof Error ? failure.message : String(failure)}`,
      'BACKUP_LOG_REWOUND',
    )
  }

  /** Lets SQLite write over the log. */
  async release(): Promise<void> {
    this.failure = null
    await this.close()
  }

  private async close(): Promise<void> {
    const { reader } = this
    this.reader = null
    if (this.holding) this.moves++
    this.holding = false
    await reader?.close().catch(() => undefined)
  }
}
