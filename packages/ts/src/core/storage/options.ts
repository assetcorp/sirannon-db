import * as v from 'valibot'
import { StorageError } from './errors.js'
import type { PageStore, StorageLimits, StorageOptions } from './types.js'

const MIB = 1024 * 1024
const LONGEST_TIMER_MS = 2_147_483_647
const DEFAULT_CACHE_BYTES = 256 * MIB
const DEFAULT_MAX_PENDING_BYTES = 1024 * MIB
const DEFAULT_UPLOAD_INTERVAL_MS = 10_000
const DEFAULT_REQUEST_TIMEOUT_MS = 30_000
const DEFAULT_REGISTRY_CACHE_BYTES = 10 * 1024 * MIB
const DEFAULT_REGISTRY_MAX_PENDING_BYTES = 10 * 1024 * MIB
const DEFAULT_PARALLEL_REQUESTS = 256
const DEFAULT_READ_THREADS = 16
const MOST_READ_THREADS = 1024

const STORE_CALLS = [
  'writePiece',
  'writePieceIfAbsent',
  'readPiece',
  'readPieceRange',
  'listPieces',
  'deletePiece',
] as const satisfies readonly (keyof PageStore)[]

const bytes = v.pipe(v.number(), v.safeInteger(), v.minValue(1))
const milliseconds = v.pipe(v.number(), v.safeInteger(), v.minValue(1), v.maxValue(LONGEST_TIMER_MS))
const count = v.pipe(v.number(), v.safeInteger(), v.minValue(1))

const OPTIONS = v.strictObject({
  store: v.custom<PageStore>(
    store =>
      typeof store === 'object' &&
      store !== null &&
      STORE_CALLS.every(call => typeof (store as Record<string, unknown>)[call] === 'function'),
  ),
  name: v.optional(v.pipe(v.string(), v.minLength(1))),
  confirmWrites: v.optional(v.picklist(['disk', 'store'])),
  cacheBytes: v.optional(bytes),
  maxPendingBytes: v.optional(bytes),
  uploadPendingBytes: v.optional(bytes),
  uploadIntervalMs: v.optional(milliseconds),
  uploadOnClose: v.optional(v.boolean()),
  requestTimeoutMs: v.optional(milliseconds),
})

const LIMITS = v.strictObject({
  cacheBytes: v.optional(bytes),
  maxPendingBytes: v.optional(bytes),
  parallelRequests: v.optional(count),
  readThreads: v.optional(v.pipe(count, v.maxValue(MOST_READ_THREADS))),
})

/**
 * The settings of one database in object storage mode, with a value for every option.
 *
 * @internal
 */
export type ResolvedStorage = Required<StorageOptions>

/**
 * The limits of one registry for object storage mode, with a value for every limit.
 *
 * @internal
 */
export type ResolvedStorageLimits = Required<StorageLimits>

function invalid(subject: string, issues: readonly v.BaseIssue<unknown>[]): StorageError {
  const [issue] = issues
  const path = issue ? v.getDotPath(issue) : null
  return new StorageError(
    path === 'store'
      ? `${subject}.store must be an object with the calls ${STORE_CALLS.join(', ')}`
      : `${subject}${path === null ? '' : `.${path}`} is invalid: ${issue?.message ?? 'unknown value'}`,
    'INVALID_STORAGE',
  )
}

/**
 * Checks the storage options of a database and fills in the default for each one that the caller omits.
 *
 * @param databaseId - The identifier that the database opens under, which is the default name in the store.
 * @param options - The options from the caller.
 * @returns The options with a value for each one.
 * @throws A {@link StorageError} with `INVALID_STORAGE` when an option is invalid or the store lacks a call.
 * @internal
 */
export function resolveStorageOptions(databaseId: string, options: StorageOptions): ResolvedStorage {
  const parsed = v.safeParse(OPTIONS, options)
  if (!parsed.success) throw invalid('storage', parsed.issues)
  const { output } = parsed
  const maxPendingBytes = output.maxPendingBytes ?? DEFAULT_MAX_PENDING_BYTES
  const uploadPendingBytes = output.uploadPendingBytes ?? Math.ceil(maxPendingBytes / 2)
  if (uploadPendingBytes > maxPendingBytes) {
    throw new StorageError('storage.uploadPendingBytes must be at most storage.maxPendingBytes', 'INVALID_STORAGE')
  }
  return {
    store: output.store,
    name: output.name ?? databaseId,
    confirmWrites: output.confirmWrites ?? 'disk',
    cacheBytes: output.cacheBytes ?? DEFAULT_CACHE_BYTES,
    maxPendingBytes,
    uploadPendingBytes,
    uploadIntervalMs: output.uploadIntervalMs ?? DEFAULT_UPLOAD_INTERVAL_MS,
    uploadOnClose: output.uploadOnClose ?? true,
    requestTimeoutMs: output.requestTimeoutMs ?? DEFAULT_REQUEST_TIMEOUT_MS,
  }
}

/**
 * Checks the storage limits of a registry and fills in the default for each one that the caller omits.
 *
 * @param limits - The limits from the caller.
 * @returns The limits with a value for each one.
 * @throws A {@link StorageError} with `INVALID_STORAGE` when a limit is invalid.
 * @internal
 */
export function resolveStorageLimits(limits: StorageLimits | undefined): ResolvedStorageLimits {
  const parsed = v.safeParse(LIMITS, limits ?? {})
  if (!parsed.success) throw invalid('storageLimits', parsed.issues)
  const { output } = parsed
  return {
    cacheBytes: output.cacheBytes ?? DEFAULT_REGISTRY_CACHE_BYTES,
    maxPendingBytes: output.maxPendingBytes ?? DEFAULT_REGISTRY_MAX_PENDING_BYTES,
    parallelRequests: output.parallelRequests ?? DEFAULT_PARALLEL_REQUESTS,
    readThreads: output.readThreads ?? DEFAULT_READ_THREADS,
  }
}
