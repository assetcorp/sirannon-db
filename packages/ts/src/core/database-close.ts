import type { DatabaseRuntime } from './database-create.js'

/**
 * Closes every connection and controller of an open database, each one whatever the failure of an earlier one.
 *
 * @param runtime - The open database.
 * @param closeListeners - The functions to call once every connection is closed.
 * @throws The first failure.
 * @internal
 */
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
    () => runtime.storageMover.cancel(),
    () => runtime.cdc.closeLiveConnection(),
    () => runtime.writes.drain(),
    () => runtime.writerLock.settle(),
    () => runtime.retention.close(),
    () => runtime.storage.finish(),
    () => runtime.backups.stopCycle(),
    () => runtime.pool.close(),
    () => runtime.storage.close(),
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
