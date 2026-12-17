import type { Database } from './database.js'
import type { SQLiteConnection } from './driver/types.js'
import type { SirannonError } from './errors.js'
import type { ExecutionDeadline } from './execution-deadline.js'
import type { ExecuteResult } from './query-types.js'
import { ReplicationError } from './sync/errors.js'
import type { HLC } from './sync/hlc.js'

export type PageMaintenance = <T>(
  work: (writer: SQLiteConnection, source: { nodeId: string; hlc: HLC }) => Promise<T>,
) => Promise<T>

export type ReplicatedWrites = Pick<
  Database,
  'execute' | 'executeBatch' | 'executeTransaction' | 'transaction' | 'migrate' | 'rollback'
> & {
  stop(): Promise<void>
  inTransaction(): boolean
  maintenance?: PageMaintenance
  skipPrune?: boolean
  sweep?: (sql: string, params: unknown[]) => Promise<ExecuteResult | null>
  authorizeRead?: (
    level?: string,
  ) => Promise<{ conn: SQLiteConnection; deadline: ExecutionDeadline | null } | undefined>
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

  constructor(private readonly databaseId: string) {}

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
    let registered = true
    return () => {
      if (!registered) return
      registered = false
      this.count--
      if (this.writes === writes) {
        this.writes = undefined
        this.pooled = false
      }
    }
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
   * Refuses the operation while an engine runs, and otherwise refuses every engine that starts before the returned
   * call ends the replacement.
   *
   * @param operation - The operation that replaces the file, as the error message states it.
   * @param refuseEngine - Builds the error that an engine which starts during the replacement receives.
   * @returns The call that ends the replacement.
   * @throws A `ReplicationError` with `REPLICATION_ACTIVE` while an engine runs.
   */
  beginReplacement(operation: string, refuseEngine: () => SirannonError): () => void {
    this.assertNone(operation)
    const refusal = () => refuseEngine()
    this.replacements.add(refusal)
    return () => {
      this.replacements.delete(refusal)
    }
  }
}
