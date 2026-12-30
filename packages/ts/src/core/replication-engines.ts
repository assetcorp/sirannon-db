import type { ReplicatedChangeLog } from './cdc/change-log-guard.js'
import type { Database } from './database.js'
import type { SQLiteConnection } from './driver/types.js'
import type { SirannonError } from './errors.js'
import type { ExecutionDeadline } from './execution-deadline.js'
import type { ExecuteResult } from './query-types.js'
import type { GroupRoot } from './storage/group.js'
import { ReplicationError } from './sync/errors.js'
import type { HLC } from './sync/hlc.js'

export type PageMaintenance = <T>(
  work: (writer: SQLiteConnection, source: { nodeId: string; hlc: HLC }) => Promise<T>,
) => Promise<T>

export interface PageCompaction {
  readonly exportBytesPerSecond?: number
  /** Whether a replica starts from a root of the compacted file in the object store. */
  readonly needsRoot: boolean
  verify(): Promise<void>
  beginExport(path: string): Promise<void>
  endExport(): Promise<void>
  /**
   * Sends the compacted file to the replicas.
   *
   * @param target - The writer of the file.
   * @param openReader - Opens a second connection to the file.
   * @param isStored - Whether the object store holds the file, so that each replica that shares the name of the
   * database in the store takes the file from there.
   */
  stage(target: SQLiteConnection, openReader: () => Promise<SQLiteConnection>, isStored: boolean): Promise<void>
  catchUp(target: SQLiteConnection): Promise<void>
  prepare(target: SQLiteConnection): Promise<void>
  capture(target: SQLiteConnection): Promise<void>
  /**
   * Makes each replica that shares the name in the object store open the compacted file from there, before the file
   * takes the place of the database.
   *
   * @param root - The root of the file at its last commit.
   */
  shareRoot(root: GroupRoot): Promise<void>
  installed(): Promise<void>
  wait(): Promise<void>
  cancel(): void
}

export interface TransactionReader {
  conn: SQLiteConnection
  deadline: ExecutionDeadline | null
  join?: <T>(sql: string, run: () => Promise<T>) => Promise<T>
}

export type ReplicatedWrites = Pick<
  Database,
  'execute' | 'executeBatch' | 'executeTransaction' | 'transaction' | 'migrate' | 'rollback'
> & {
  stop(): Promise<void>
  inTransaction(): boolean
  readonly compaction?: PageCompaction
  maintenance?: PageMaintenance
  authorizeMaintenance?: () => Promise<void>
  /** Says which changes the other nodes need, for the database to prune its change log around them. */
  readonly changeLog: ReplicatedChangeLog
  sweep?: (sql: string, params: unknown[]) => Promise<ExecuteResult | null>
  authorizeRead?: (level?: string) => Promise<TransactionReader | undefined>
}

/**
 * Counts the replication engines that write to one database through a separate writer connection, so that the
 * database can refuse an operation that would replace its file under those connections.
 *
 * @internal
 */
export class RegisteredReplicationEngines {
  private count = 0
  writes: ReplicatedWrites | undefined
  pooled = false
  deferred?: () => Promise<void>
  private readonly replacements = new Set<() => SirannonError>()
  private readonly listeners = new Set<() => void>()

  constructor(private readonly databaseId: string) {}

  /** Returns `true` while at least one engine is registered. */
  get registered(): boolean {
    return this.count > 0
  }

  /** Returns `true` while an operation replaces the database file. */
  get replacing(): boolean {
    return this.replacements.size > 0
  }

  /**
   * Registers a function to call after an engine registers or stops, and after an operation has replaced the file.
   *
   * @param listener - The function to call, which must return at once.
   * @returns A function that removes the registration.
   */
  onChange(listener: () => void): () => void {
    this.listeners.add(listener)
    return () => {
      this.listeners.delete(listener)
    }
  }

  get keepsWriterOpen(): boolean {
    return this.replacements.size > 0 || (this.count > 0 && !this.pooled)
  }

  /** Returns `true` while an engine runs or an operation replaces the database file. */
  get active(): boolean {
    return this.count > 0 || this.replacements.size > 0
  }

  /**
   * Records one running engine, and returns the call that removes the record, which does nothing after its first
   * call.
   *
   * @returns The call that removes the record.
   * @throws The error of a file replacement under way, which would leave the engine on the replaced file.
   */
  register(writes?: ReplicatedWrites, pooled = false): () => void {
    const replacement = this.replacements.values().next()
    if (replacement.done !== true) throw replacement.value()
    if (writes && this.count > 0)
      throw new ReplicationError('The database already belongs to a replication group', 'REPLICATION_ACTIVE')
    this.count++
    this.writes = writes
    this.pooled = pooled
    this.notify()
    let registered = true
    return () => {
      if (!registered) return
      registered = false
      this.count--
      if (this.writes === writes) {
        this.writes = undefined
        this.pooled = false
      }
      this.notify()
    }
  }

  private notify(): void {
    for (const listener of [...this.listeners]) listener()
  }

  /**
   * Throws when an engine runs, because the engine's writer connection would stay on the replaced file.
   *
   * @param operation - The operation that would replace the file, as the error message states it.
   * @throws A `ReplicationError` with `REPLICATION_ACTIVE` while an engine runs.
   */
  assertNone(operation: string): void {
    if (this.count === 0) return
    throw new ReplicationError(
      `A replication engine writes to database '${this.databaseId}' through a separate writer connection, and a ${operation} would leave that connection on the replaced file. Stop the engine, run the ${operation}, and then start the engine again.`,
      'REPLICATION_ACTIVE',
    )
  }

  /**
   * Reserves the file for replacement and keeps new engines from opening it.
   * @param operation - The reason for replacing the file.
   * @param refuseEngine - The error for an engine that starts during replacement.
   * @returns The primary's copy operation, if any, and the call that releases the file.
   */
  beginReplacement(operation: 'compaction' | 'key change' | 'storage move', refuseEngine: () => SirannonError) {
    const pages = operation === 'compaction' && this.pooled && this.count === 1 ? this.writes?.compaction : undefined
    if (!pages && operation === 'compaction' && this.pooled && this.count > 0)
      throw new ReplicationError(
        'Only a primary at feature level 6 or higher can compact a live group',
        'REPLICATION_ACTIVE',
      )
    const movesUnderGroup = operation === 'storage move' && this.pooled && this.count === 1
    if (!pages && !movesUnderGroup) this.assertNone(operation)
    const refusal = () => refuseEngine()
    this.replacements.add(refusal)
    return {
      pages,
      end: () => {
        if (this.replacements.delete(refusal)) this.notify()
      },
    }
  }
}
