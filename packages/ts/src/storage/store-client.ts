import { setTimeout as delay } from 'node:timers/promises'
import { withinDeadline } from '../core/backup/destination-deadline.js'
import { StorageError } from '../core/storage/errors.js'
import type { PageStore } from '../core/storage/types.js'
import type { RequestLimiter } from './request-limiter.js'

const READ_TRIES = 2
const WRITE_TRIES = 3
const FIRST_RETRY_DELAY_MS = 100

/**
 * Describes one piece in the store.
 *
 * @internal
 */
export interface ListedPiece {
  index: number
  byteLength: number
}

/**
 * Sends the requests of one database to its object store, with a deadline on each request and a limit on the requests
 * that all databases send at one time.
 *
 * @internal
 */
export class StoreClient {
  private readonly reads = {}
  private readonly writes = {}

  constructor(
    private store: PageStore,
    readonly name: string,
    private timeoutMs: number,
    private readonly limiter: RequestLimiter,
  ) {}

  /**
   * Sends every later request through another client of the same store.
   *
   * @param store - The client from the caller.
   * @param timeoutMs - The longest that one request can take.
   */
  use(store: PageStore, timeoutMs: number): void {
    this.store = store
    this.timeoutMs = timeoutMs
  }

  private async request<T>(caller: object, action: string, tries: number, send: () => Promise<T>): Promise<T> {
    for (let attempt = 1; ; attempt++) {
      try {
        return await this.limiter.run(caller, () =>
          withinDeadline(
            send(),
            this.timeoutMs,
            () =>
              new StorageError(
                `The object store gives no answer within ${this.timeoutMs} ms to a request to ${action}`,
                'STORAGE_UNAVAILABLE',
              ),
          ),
        )
      } catch (err) {
        if (attempt === tries) {
          if (err instanceof StorageError) throw err
          const reason = err instanceof Error ? err.message : String(err)
          throw new StorageError(`The object store cannot ${action}: ${reason}`, 'STORAGE_UNAVAILABLE', err)
        }
        await delay(FIRST_RETRY_DELAY_MS * 2 ** (attempt - 1))
      }
    }
  }

  /**
   * Returns the index and the length of every piece of the database.
   *
   * @returns The pieces in the order of their index.
   */
  async list(): Promise<ListedPiece[]> {
    const pieces = await this.request(this.reads, `list the pieces of '${this.name}'`, READ_TRIES, async () =>
      this.store.listPieces(this.name),
    )
    return pieces
      .map(({ index, byteLength }) => ({ index: Number(index), byteLength: Number(byteLength) }))
      .sort((a, b) => a.index - b.index)
  }

  /**
   * Returns some of the bytes of one piece.
   *
   * @param piece - The index of the piece.
   * @param offset - The first byte to return.
   * @param length - The number of bytes to return.
   * @returns The bytes.
   */
  readRange(piece: number, offset: number, length: number): Promise<Buffer> {
    return this.request(this.reads, `return piece ${piece} of '${this.name}'`, READ_TRIES, async () => {
      const bytes = await this.store.readPieceRange(this.name, piece, offset, length)
      if (!(bytes instanceof Uint8Array) || bytes.byteLength !== length) {
        throw new StorageError(
          `The object store returns ${bytes?.byteLength ?? 'no'} bytes of piece ${piece} for a request of ${length} bytes`,
          'STORAGE_UNAVAILABLE',
        )
      }
      return Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength)
    })
  }

  /**
   * Stores a piece where the store holds none.
   *
   * @param piece - The index of the piece.
   * @param bytes - The bytes of the piece.
   * @returns `true` when the store takes the piece, and `false` when it holds one at that index, which can come from
   * an earlier try of the same call.
   */
  async write(piece: number, bytes: Uint8Array): Promise<boolean> {
    const stored = await this.request(this.writes, `store piece ${piece} of '${this.name}'`, WRITE_TRIES, async () =>
      this.store.writePieceIfAbsent(this.name, piece, bytes),
    )
    return stored === true
  }

  /**
   * Deletes a piece.
   *
   * @param piece - The index of the piece.
   */
  async remove(piece: number): Promise<void> {
    await this.request(this.writes, `delete piece ${piece} of '${this.name}'`, READ_TRIES, async () =>
      this.store.deletePiece(this.name, piece),
    )
  }
}
