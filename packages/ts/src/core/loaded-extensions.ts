import { bindPages } from './driver/pages.js'
import type { SQLiteConnection, SQLiteDriver } from './driver/types.js'
import { ExtensionError } from './errors.js'
import { loadExtension } from './extension-loader.js'

function forwardingConnection(connection: SQLiteConnection, onClose: () => void): SQLiteConnection {
  const { loadExtension, runBatch, runBatchSummary, runGroup, withTimeLimit } = connection
  const forwarding: SQLiteConnection = {
    ...(connection.copyRunsOffCallerThread === undefined
      ? {}
      : { copyRunsOffCallerThread: connection.copyRunsOffCallerThread }),
    exec: sql => connection.exec(sql),
    prepare: sql => connection.prepare(sql),
    transaction: fn => connection.transaction(fn),
    close: async () => {
      onClose()
      await connection.close()
    },
  }
  if (loadExtension) forwarding.loadExtension = path => loadExtension.call(connection, path)
  if (runBatch) forwarding.runBatch = (sql, paramsBatch) => runBatch.call(connection, sql, paramsBatch)
  if (runBatchSummary) {
    forwarding.runBatchSummary = (sql, paramsBatch) => runBatchSummary.call(connection, sql, paramsBatch)
  }
  if (runGroup) forwarding.runGroup = (units, opening) => runGroup.call(connection, units, opening)
  if (withTimeLimit) forwarding.withTimeLimit = timeLimitMs => withTimeLimit.call(connection, timeLimitMs)
  bindPages(forwarding, connection)
  return forwarding
}

/**
 * Records the resolved path of every compiled extension that a database has
 * loaded, and tracks every connection that the database opens beyond its pool,
 * so that each of those connections can call the extensions' functions. SQLite
 * scopes a loaded extension to the connection that loaded it, and a database
 * opens a new connection for each consistent snapshot read and one more for its
 * live queries.
 *
 * This class performs loads and opens one at a time, so a connection either
 * opens after a load and loads that extension as it opens, or opens before the
 * load and is one of the connections that the load covers.
 *
 * @internal
 */
export class LoadedExtensions {
  private readonly resolvedPaths: string[] = []
  private readonly openedConnections = new Set<SQLiteConnection>()
  private queue: Promise<unknown> = Promise.resolve()

  constructor(private readonly driver: SQLiteDriver) {}

  private runInTurn<T>(operation: () => Promise<T>): Promise<T> {
    const result = this.queue.then(operation, operation)
    this.queue = result.catch(() => undefined)
    return result
  }

  private async loadRecorded(connection: SQLiteConnection): Promise<void> {
    for (const resolvedPath of this.resolvedPaths) {
      if (!connection.loadExtension) {
        throw new ExtensionError(resolvedPath, 'The current driver opened a connection with no extension loading call')
      }
      await connection.loadExtension(resolvedPath)
    }
  }

  /**
   * Loads an extension into the pool's connections and every tracked connection, then records its resolved path.
   *
   * @param poolConnections - Returns the pool's open connections, which this method reads in its turn, so that a
   * reader that {@link LoadedExtensions.admit} adds before the load is one of the connections that the load covers.
   * @param extensionPath - The extension to load.
   */
  load(poolConnections: () => readonly SQLiteConnection[], extensionPath: string): Promise<void> {
    return this.runInTurn(async () => {
      const resolved = await loadExtension(
        this.driver,
        [...poolConnections(), ...this.openedConnections],
        extensionPath,
      )
      if (!this.resolvedPaths.includes(resolved)) this.resolvedPaths.push(resolved)
    })
  }

  /**
   * Loads every recorded extension into a connection that the pool opened after its other connections, then adds it
   * to the pool in the same turn, so that the connection either loads an extension as it joins or joins before the
   * load that covers it.
   *
   * @param connection - The new pool connection.
   * @param add - Adds the connection to the pool.
   */
  admit(connection: SQLiteConnection, add: () => void): Promise<void> {
    return this.runInTurn(async () => {
      await this.loadRecorded(connection)
      add()
    })
  }

  /** Loads every recorded extension into connections that replaced the ones that the database loaded them into. */
  reload(connections: readonly SQLiteConnection[]): Promise<void> {
    return this.runInTurn(async () => {
      for (const connection of connections) await this.loadRecorded(connection)
    })
  }

  /**
   * Opens a connection, loads every recorded extension into it, and returns a
   * wrapper that forwards each call to it. Closing the wrapper stops the
   * tracking and closes the connection underneath.
   *
   * @param openConnection - The function that opens the connection that this database needs.
   * @returns The wrapper to read and write through.
   */
  open(openConnection: () => Promise<SQLiteConnection>): Promise<SQLiteConnection> {
    return this.runInTurn(async () => {
      const connection = await openConnection()
      try {
        await this.loadRecorded(connection)
      } catch (err) {
        await connection.close().catch(() => undefined)
        throw err
      }

      const tracked = forwardingConnection(connection, () => {
        this.openedConnections.delete(tracked)
      })
      this.openedConnections.add(tracked)
      return tracked
    })
  }
}
