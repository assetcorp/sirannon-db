import { SirannonError } from '../errors.js'
import type { DatabaseFileSystem } from './file-system.js'
import type { SQLiteDriver } from './types.js'

function boundFileSystem(files: DatabaseFileSystem): DatabaseFileSystem {
  return Object.freeze({
    exists: files.exists.bind(files),
    readStart: files.readStart.bind(files),
    remove: files.remove.bind(files),
    rename: files.rename.bind(files),
  })
}

/**
 * Returns a frozen {@link SQLiteDriver} that holds your implementation's capabilities, its `open` function, and only the optional members that Sirannon supports.
 *
 * Sirannon binds each of those functions to `config`, so that a method of a class instance can read the fields of that instance through `this`.
 *
 * @param config - The driver implementation, which can be a plain object or an instance of a class.
 * @returns The driver, which you can pass to a `Sirannon` registry.
 *
 * @public
 */
export function defineDriver(config: SQLiteDriver): SQLiteDriver {
  if (!config.capabilities || typeof config.open !== 'function') {
    throw new SirannonError('Driver must define capabilities and open()', 'INVALID_DRIVER')
  }
  if (config.worker !== undefined && typeof config.worker.specifier !== 'string') {
    throw new SirannonError('Driver worker entry must define a string specifier', 'INVALID_DRIVER')
  }
  return Object.freeze({
    capabilities: Object.freeze({
      ...config.capabilities,
      encryption: config.capabilities.encryption === true,
      columnDetails: config.capabilities.columnDetails === true,
      executionTimeouts: config.capabilities.executionTimeouts === true,
    }),
    open: config.open.bind(config),
    ...(config.worker ? { worker: Object.freeze({ ...config.worker }) } : {}),
    ...(config.startWriterHost ? { startWriterHost: config.startWriterHost.bind(config) } : {}),
    ...(config.createWriterContext ? { createWriterContext: config.createWriterContext.bind(config) } : {}),
    ...(config.createBackupEngine ? { createBackupEngine: config.createBackupEngine.bind(config) } : {}),
    ...(config.resolveExtensionPath ? { resolveExtensionPath: config.resolveExtensionPath.bind(config) } : {}),
    ...(config.files ? { files: boundFileSystem(config.files) } : {}),
    ...(config.watchDatabaseFile ? { watchDatabaseFile: config.watchDatabaseFile.bind(config) } : {}),
    ...(config.createStorageEngine ? { createStorageEngine: config.createStorageEngine.bind(config) } : {}),
  })
}
