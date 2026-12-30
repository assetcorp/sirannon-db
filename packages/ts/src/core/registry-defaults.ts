import type { EncryptionKeySource } from './encryption/key.js'
import { SirannonError } from './errors.js'
import type { StorageOptions } from './storage/types.js'
import type { DatabaseOptions, SirannonOptions } from './types.js'

/**
 * Records the key that a finished key change left a database under, so that the reopen after a restore opens it under
 * that key.
 *
 * @param opened - The path and options that the registry reopens the database with.
 * @param key - The key function of the new key, or `null` for a plaintext file.
 * @internal
 */
export function rememberEncryptionKey(
  opened: { path: string; options?: DatabaseOptions } | undefined,
  key: EncryptionKeySource | null,
): void {
  if (opened === undefined) return
  const { encryption: _replaced, ...rest } = opened.options ?? {}
  opened.options = key === null ? rest : { ...rest, encryption: { key } }
}

/**
 * Records the storage options that a finished move leaves a database under, so that a reopen after a restore uses the
 * same mode.
 *
 * @param opened - The path and options that the registry reopens the database with.
 * @param storage - The storage options, or `null` for a database on the local disk alone.
 * @internal
 */
export function rememberStorage(
  opened: { path: string; options?: DatabaseOptions } | undefined,
  storage: StorageOptions | null,
): void {
  if (opened === undefined) return
  const { storage: _replaced, ...rest } = opened.options ?? {}
  opened.options = storage === null ? rest : { ...rest, storage }
}

/**
 * Returns the registry's thread limit for a new pool.
 *
 * @param size - The maximum number of writer threads.
 * @returns The pool identity, or undefined when workers use dedicated threads.
 * @internal
 */
export function registryWriterPool(size: number | undefined): { size: number } | undefined {
  if (size === undefined) return undefined
  if (!Number.isSafeInteger(size) || size < 1)
    throw new SirannonError('writerPoolSize must be a positive safe integer', 'INVALID_WRITER_WORKER')
  return Object.freeze({ size })
}

export function withRegistryDefaults(
  registry: SirannonOptions,
  options?: DatabaseOptions,
): DatabaseOptions | undefined {
  const defaults: DatabaseOptions = {}
  if (options?.maxSizeBytes !== undefined) defaults.maxSizeBytes = options.maxSizeBytes
  const settings = options?.connectionSettings
  if (settings !== undefined) {
    if (
      settings === null ||
      typeof settings !== 'object' ||
      (Object.getPrototypeOf(settings) !== null && Object.getPrototypeOf(settings) !== Object.prototype)
    ) {
      throw new SirannonError('connectionSettings must be an object of SQLite settings', 'INVALID_CONNECTION_SETTINGS')
    }
    defaults.connectionSettings = { ...settings }
  }
  if (registry.writerWorker !== undefined && options?.writerWorker === undefined) {
    defaults.writerWorker = registry.writerWorker
  }
  if (registry.cdcRetention !== undefined && options?.cdcRetention === undefined) {
    defaults.cdcRetention = registry.cdcRetention
  }
  if (registry.deviceCursorRetention !== undefined && options?.deviceCursorRetention === undefined) {
    defaults.deviceCursorRetention = registry.deviceCursorRetention
  }
  if (registry.maxChangesHeldForDevice !== undefined && options?.maxChangesHeldForDevice === undefined) {
    defaults.maxChangesHeldForDevice = registry.maxChangesHeldForDevice
  }

  if (Object.keys(defaults).length === 0) return options
  return { ...options, ...defaults }
}
