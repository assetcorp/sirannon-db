import { toError } from './caller-callbacks.js'
import { ChangeLogRetention } from './cdc/change-log-retention.js'
import { DatabaseChangeSignal } from './cdc/change-signal.js'
import { executeAllowingColumnDrop } from './cdc/column-drop.js'
import { applyDdlSideEffectsIfRelevant } from './cdc/ddl-handler.js'
import { ServerChangeRetention } from './cdc/server-retention.js'
import { ConnectionPool } from './connection-pool.js'
import { configuredDriver, connectionPolicy } from './connection-settings.js'
import { assertChangeLogCaptureSupported, DatabaseBackupController } from './database-backup.js'
import { DatabaseCdcController } from './database-cdc.js'
import { DatabaseMigrationController } from './database-migrations.js'
import { DatabaseObserver } from './database-observability.js'
import type { DatabaseReadDeps } from './database-reads.js'
import { DatabaseSyncController } from './database-sync.js'
import { DatabaseWriteController } from './database-writes.js'
import { DEFAULT_SYNCHRONOUS } from './driver/synchronous.js'
import type { SQLiteConnection, SQLiteDriver } from './driver/types.js'
import { DatabaseEncryptionController } from './encryption/controller.js'
import { EncryptionError } from './encryption/errors.js'
import type { EncryptionKeySource } from './encryption/key.js'
import { explainKeyAfterInterruptedChange, recoverInterruptedKeyChange } from './encryption/key-change-recovery.js'
import { writeKeyId } from './encryption/key-metadata.js'
import { EncryptionKeyring } from './encryption/keyring.js'
import { SirannonError } from './errors.js'
import { DatabaseFileConnections } from './file-connections.js'
import { GroupCommitter } from './group-committer.js'
import { HookRegistry } from './hooks/registry.js'
import { LoadedExtensions } from './loaded-extensions.js'
import type { MetricsCollector } from './metrics/collector.js'
import { RegisteredReplicationEngines } from './replication-engines.js'
import { assertRowExpiryLoaded, startExpirySweep } from './row-expiry/sweep-target.js'
import type { ExpirySweep, RowExpiry } from './row-expiry/types.js'
import { snapshotLoadPending } from './sync/snapshot-apply.js'
import type { DatabaseOptions } from './types.js'
import { resolveWriterWorkerConfig } from './worker/config.js'
import { WriteGate } from './worker/gate.js'
import { WriterLock } from './writer-lock.js'

const IN_MEMORY_PATH = ':memory:'
const URI_PATH_PREFIX = 'file:'
const DEFAULT_CDC_POLL_INTERVAL_MS = 50

function isPlainFilePath(path: string): boolean {
  return path !== '' && path !== IN_MEMORY_PATH && !path.startsWith(URI_PATH_PREFIX)
}

export interface DatabaseInternals {
  writerPool?: { size: number }
  parentHooks?: HookRegistry
  metrics?: MetricsCollector
  onEncryptionChanged?: (key: EncryptionKeySource | null) => void
  rowExpiry?: RowExpiry
  /** The retention settings of the servers that serve the registry. */
  serverRetention?: ServerChangeRetention
}

export interface DatabaseRuntime {
  driver: SQLiteDriver
  fileConnections: DatabaseFileConnections
  encryption: DatabaseEncryptionController
  replicationEngines: RegisteredReplicationEngines
  pool: ConnectionPool
  writeGate: WriteGate
  writerLock: WriterLock
  hookRegistry: HookRegistry
  observer: DatabaseObserver
  backups: DatabaseBackupController
  cdc: DatabaseCdcController
  retention: ChangeLogRetention
  sync: DatabaseSyncController
  groupCommitter: GroupCommitter
  writes: DatabaseWriteController
  reads: DatabaseReadDeps
  migrations: DatabaseMigrationController
  rowExpiry: boolean
  expirySweep: ExpirySweep | null
  loadExtension: (extensionPath: string) => Promise<void>
}

function encryptionKeyringFor(driver: SQLiteDriver, options: DatabaseOptions | undefined): EncryptionKeyring {
  const encryption = options?.encryption
  if (encryption === undefined) return new EncryptionKeyring(null)
  if (typeof encryption?.key !== 'function') {
    throw new EncryptionError(
      'The encryption option needs a key function that returns 32 key bytes',
      'INVALID_ENCRYPTION_KEY',
    )
  }
  if (!driver.capabilities.encryption) {
    throw new EncryptionError(
      'The driver that this Sirannon uses cannot encrypt a database, so it cannot open one with the encryption option',
      'ENCRYPTION_UNSUPPORTED',
    )
  }
  return new EncryptionKeyring(encryption.key)
}

export async function createDatabaseRuntime(
  id: string,
  path: string,
  baseDriver: SQLiteDriver,
  options?: DatabaseOptions,
  internals?: DatabaseInternals,
): Promise<DatabaseRuntime> {
  const policy = connectionPolicy(options)
  const driver = policy ? configuredDriver(baseDriver, policy) : baseDriver
  const writerWorker = resolveWriterWorkerConfig(options?.writerWorker ?? internals?.writerPool !== undefined)
  writerWorker.host.policy = policy
  writerWorker.host.pool = internals?.writerPool
  const readOnly = options?.readOnly ?? false
  if (writerWorker.enabled && !readOnly && !driver.startWriterHost) {
    throw new SirannonError(
      `writerWorker is enabled for database '${id}' but the driver does not carry a worker entry; use a driver that supports worker offload or disable writerWorker`,
      'WRITER_WORKER_UNSUPPORTED',
    )
  }

  if (options?.backups && !readOnly) {
    assertChangeLogCaptureSupported(driver, id, path, options.walMode ?? true, options.backups)
  }

  const keyring = encryptionKeyringFor(driver, options)
  const interrupted = await recoverInterruptedKeyChange(driver, path, readOnly)
  const extensions = new LoadedExtensions(driver)
  const replicationEngines = new RegisteredReplicationEngines(id)
  const pooledBackup = options?.backups !== undefined && writerWorker.enabled && internals?.writerPool !== undefined
  const closesIdleWriter =
    !readOnly &&
    (options?.backups === undefined || pooledBackup) &&
    (!writerWorker.enabled || internals?.writerPool !== undefined) &&
    driver.capabilities.multipleConnections &&
    isPlainFilePath(path)
  const closeIdleWriterExclusively = (close: () => Promise<void>): void => {
    void writerLock
      .detached(() =>
        writerLock.runWithoutChangeSignal(async () => {
          if (!pooledBackup || (await backups.canReleaseWriter())) await close()
        }),
      )
      .catch(() => undefined)
  }
  let opening = true
  let retention: ChangeLogRetention | undefined
  let pool: ConnectionPool
  const writerLock = new WriterLock(
    driver.createWriterContext?.(),
    () => pool.writerReady(),
    () => pool.recordHoldEnded(),
  )
  const backups = new DatabaseBackupController(
    op => writerLock.run(op),
    () => pool.acquireWriter(),
    driver.capabilities,
    id,
    path,
    driver.createBackupEngine?.(driver),
    () => keyring.keyId,
    closesIdleWriter && pooledBackup ? (needed, op) => writerLock.runMaintenance(needed, op) : undefined,
  )
  try {
    pool = await ConnectionPool.create({
      driver,
      path,
      readOnly: options?.readOnly,
      readPoolSize: options?.readPoolSize ?? 4,
      connectionIdleTimeout: options?.connectionIdleTimeout,
      ...(closesIdleWriter ? { closeIdleWriterExclusively } : {}),
      keepsWriterOpen: () => opening || replicationEngines.keepsWriterOpen || backups.copying,
      walMode: options?.walMode ?? true,
      synchronous: options?.synchronous,
      ...(options?.backups ? { walAutoCheckpoint: 0 } : {}),
      useWriterWorker: writerWorker.enabled && !readOnly,
      workerHostOptions: writerWorker.host,
      keyring,
      prepareReopened: connections => extensions.reload(connections),
      admitReader: (reader, add) => extensions.admit(reader, add),
    })
  } catch (err) {
    throw interrupted === null ? err : explainKeyAfterInterruptedChange(err, interrupted)
  }
  try {
    if (keyring.encrypted && !readOnly) await writeKeyId(pool.acquireWriter(), keyring.keyId)

    const writeGate = new WriteGate(writerWorker.enabled ? writerWorker.maxPendingWrites : 0, writerWorker.retryAfterMs)
    const hookRegistry = new HookRegistry()
    const observer = new DatabaseObserver(
      id,
      hookRegistry,
      internals?.parentHooks ?? null,
      internals?.metrics ?? null,
      driver.capabilities.rowCounts === true,
    )
    const canOpenSnapshotConnection = driver.capabilities.multipleConnections && path !== ':memory:'
    const fileConnections = new DatabaseFileConnections(baseDriver, path, keyring, extensions, policy)
    const openSnapshotConnection = () => fileConnections.open({ readonly: true, walMode: false })
    const watchFile = driver.watchDatabaseFile
    const changeSignal = new DatabaseChangeSignal(
      watchFile === undefined ? null : (onChange, onLost) => watchFile(path, onChange, onLost),
      path !== IN_MEMORY_PATH,
      operation => writerLock.detached(operation),
    )
    writerLock.onRelease(changeSignal.notify)
    const readChangeLog = <T>(read: (conn: SQLiteConnection) => Promise<T>): Promise<T> =>
      pool.readerCount > 0 && !pool.suspended
        ? pool.withReader(read)
        : writerLock.runWithoutChangeSignal(() => read(pool.acquireWriter()))
    const pollInterval = options?.cdcPollInterval ?? DEFAULT_CDC_POLL_INTERVAL_MS
    retention = new ChangeLogRetention({
      engines: replicationEngines,
      servers: internals?.serverRetention ?? new ServerChangeRetention(),
      options: options ?? {},
      replicated: options?.replicated === true,
      pollIntervalMs: pollInterval,
      readChangeLog,
      acquireWriter: () => pool.acquireWriter(),
      runWithoutChangeSignal: op => writerLock.runWithoutChangeSignal(op),
      detached: op => writerLock.detached(op),
      onFailing: cause => {
        const error = toError(cause)
        cdc.subscriptions?.reportError(error)
        internals?.metrics?.trackChangeLogFailure({ databaseId: id, error })
      },
    })
    if (readOnly) retention.stop()
    writerLock.onRelease(retention.noteWrite)
    const cdc: DatabaseCdcController = new DatabaseCdcController({
      replicationEngines,
      runExclusive: op => writerLock.run(op),
      readChangeLog,
      acquireWriter: () => pool.acquireWriter(),
      signal: changeSignal,
      pollInterval,
      retention,
      openSnapshotConnection: canOpenSnapshotConnection ? openSnapshotConnection : null,
      onDispatched: internals?.metrics?.observeDispatch(id),
    })
    const sync = new DatabaseSyncController(
      op => writeGate.run(() => writerLock.run(op)),
      () => pool.acquireWriter(),
      cdc,
      retention,
    )
    if (!readOnly && (await snapshotLoadPending(pool.acquireWriter()))) {
      sync.seedSnapshotGate()
    }
    const groupCommitter = new GroupCommitter(writerLock, {
      acquireWriter: () => pool.acquireWriter(),
      afterCommit: (writer, sql) => applyDdlSideEffectsIfRelevant(cdc.changeTracker, writer, sql),
      runUngroupable: (writer, sql, run) => executeAllowingColumnDrop(cdc.changeTracker, writer, sql, run),
      stampStatements: stampOptions => cdc.stampStatements(stampOptions),
      stampOpening: () => cdc.stampOpening(),
      stamps: () => cdc.stamps,
    })

    const writes = new DatabaseWriteController({
      pool,
      writeGate,
      writerLock,
      groupCommitter,
      cdc,
      observer,
      synchronous: options?.synchronous ?? DEFAULT_SYNCHRONOUS,
      walMode: options?.walMode ?? true,
      capturesChangeLog: options?.backups !== undefined && !readOnly,
      executionTimeouts: driver.capabilities.executionTimeouts === true,
    })

    const migrations = new DatabaseMigrationController({
      pool,
      writerLock,
      changeTracker: () => cdc.changeTracker,
      stamper: () => cdc.activeStamper,
      rowExpiry: internals?.rowExpiry !== undefined,
    })
    if (!readOnly) await assertRowExpiryLoaded(pool.acquireWriter(), internals?.rowExpiry, id)

    fileConnections.hold({ release: () => cdc.releaseLiveConnection(), reopen: async () => {} })
    const encryption = new DatabaseEncryptionController({
      databaseId: id,
      readOnly,
      replicationEngines,
      path,
      driver,
      keyring,
      pool,
      writerLock,
      fileConnections,
      cdc,
      backups,
      onKeyChanged: internals?.onEncryptionChanged,
    })

    if (options?.backups && !readOnly) {
      if (options.replicated) backups.defer(options.backups)
      else backups.startCycle(options.backups)
    }
    const expirySweep = startExpirySweep({
      databaseId: id,
      rowExpiry: internals?.rowExpiry,
      readOnly,
      replicated: options?.replicated === true,
      read: readChangeLog,
      writes,
      replicationEngines,
    })
    if (!readOnly) await retention.open(pool.acquireWriter())
    opening = false
    return {
      driver,
      fileConnections,
      encryption,
      replicationEngines,
      pool,
      writeGate,
      writerLock,
      hookRegistry,
      observer,
      backups,
      cdc,
      retention,
      sync,
      groupCommitter,
      writes,
      reads: {
        pool,
        writerLock,
        observer,
        replicationEngines,
        executionTimeouts: driver.capabilities.executionTimeouts === true,
      },
      migrations,
      rowExpiry: internals?.rowExpiry !== undefined,
      expirySweep,
      loadExtension: extensionPath =>
        writerLock.run(() => pool.whileConnectionsOpen(() => extensions.load(() => pool.connections(), extensionPath))),
    }
  } catch (error) {
    retention?.stop()
    await backups.stopCycle().catch(() => undefined)
    await pool.close().catch(() => undefined)
    throw error
  }
}

export async function closeDatabaseRuntime(
  runtime: DatabaseRuntime,
  closeListeners: readonly (() => void | Promise<void>)[],
): Promise<void> {
  runtime.cdc.stop()
  runtime.retention.stop()
  runtime.backups.cancelAll()

  const releaseSteps = [
    async () => {
      await runtime.expirySweep?.stop()
    },
    async () => {
      await runtime.replicationEngines.writes?.stop()
    },
    () => runtime.encryption.cancel(),
    () => runtime.cdc.closeLiveConnection(),
    () => runtime.writes.drain(),
    () => runtime.writerLock.settle(),
    () => runtime.retention.close(),
    () => runtime.backups.stopCycle(),
    () => runtime.pool.close(),
  ]
  const failures: unknown[] = []
  for (const release of releaseSteps) {
    try {
      await release()
    } catch (err) {
      failures.push(err)
    }
  }

  for (const fn of [...closeListeners]) {
    try {
      await fn()
    } catch {}
  }

  if (failures.length > 0) {
    throw failures[0]
  }
}
