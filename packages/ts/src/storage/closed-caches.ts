import { readdir, stat } from 'node:fs/promises'
import { join } from 'node:path'
import { CacheTrimmer } from './cache-limits.js'
import { NATIVE_OPEN, type NativePagesConstructor } from './native-pages.js'
import { belongsToReplacement, hasReplacement } from './replacement-files.js'
import { pageMapPath } from './stored-paths.js'

const PARALLEL_CHECKS = 32
const BYTES_PER_BLOCK = 512

interface ClosedCache {
  bytes: number
  closedAt: number
}

/**
 * Counts the uploaded pages that closed databases leave on disk, and removes them without a request to the store.
 *
 * @internal
 */
export class ClosedCaches {
  private readonly caches = new Map<string, ClosedCache>()
  private readonly scanned = new Set<string>()
  private total = 0

  /**
   * @param Native - The constructor of the native layer.
   * @param isInUse - Returns whether the engine holds the files at a path open.
   */
  constructor(
    private readonly Native: NativePagesConstructor,
    private readonly isInUse: (path: string) => boolean,
  ) {}

  /** The bytes that all the counted databases leave on disk. */
  get bytes(): number {
    return this.total
  }

  /**
   * Counts a database that closes.
   *
   * @param path - The path of the database file.
   * @param bytes - The bytes of its uploaded pages on disk.
   * @param closedAt - The time of its last use, in milliseconds since the epoch.
   */
  add(path: string, bytes: number, closedAt = Date.now()): void {
    this.forget(path)
    if (bytes <= 0) return
    this.caches.set(path, { bytes, closedAt })
    this.total += bytes
  }

  /**
   * Leaves a database out of the count, because it opens.
   *
   * @param path - The path of the database file.
   */
  forget(path: string): void {
    this.total -= this.caches.get(path)?.bytes ?? 0
    this.caches.delete(path)
  }

  /** Returns the path of every counted database, from the one that closes first to the one that closes last. */
  oldest(): string[] {
    return [...this.caches].sort(([, a], [, b]) => a.closedAt - b.closedAt).map(([path]) => path)
  }

  /**
   * Counts the databases that earlier processes leave in a directory. Later calls for the same directory do nothing.
   *
   * @param directory - The directory.
   */
  async scan(directory: string): Promise<void> {
    if (this.scanned.has(directory)) return
    this.scanned.add(directory)
    const suffix = pageMapPath('')
    const paths = (await readdir(directory).catch(() => []))
      .filter(name => name.endsWith(suffix))
      .map(name => join(directory, name.slice(0, -suffix.length)))
      .filter(path => !belongsToReplacement(path))
    for (let at = 0; at < paths.length; at += PARALLEL_CHECKS) {
      await Promise.all(paths.slice(at, at + PARALLEL_CHECKS).map(path => this.count(path)))
    }
  }

  private async count(path: string): Promise<void> {
    const file = await stat(path).catch(() => null)
    if (file === null || this.isInUse(path) || this.caches.has(path)) return
    this.add(path, file.blocks * BYTES_PER_BLOCK, file.mtimeMs)
  }

  /**
   * Removes the uploaded pages of a closed database. The caller keeps the database from opening during the call.
   *
   * @param path - The path of the database file.
   * @returns The number of bytes that the removal frees.
   */
  async clear(path: string): Promise<number> {
    this.forget(path)
    if (!this.Native.isStored(path) || (await hasReplacement(path))) return 0
    const native = new this.Native(path, NATIVE_OPEN.recorded, 0, 0, () => undefined)
    try {
      const trimmer = new CacheTrimmer(
        native,
        () => null,
        () => false,
      )
      return await trimmer.trim(0)
    } finally {
      await native.close()
    }
  }
}
