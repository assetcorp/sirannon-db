import * as v from 'valibot'
import type { SQLiteConnection } from '../driver/types.js'
import { SirannonError } from '../errors.js'
import { deleteMetaValue, selectMetaValue, upsertMetaValue } from './meta-table.js'

const PAGE_COMMIT_VERSION_META_KEY = 'page_commit_version'
const storedVersion = v.object({
  version: v.pipe(v.string(), v.regex(/^(0|[1-9][0-9]{0,18})$/)),
  storeId: v.pipe(v.string(), v.minLength(1), v.maxLength(256)),
})

/**
 * The version of the group's state under which a primary makes its page commits.
 * @internal
 */
export interface PageCommitVersion {
  /** The version of the group's state that the primary holds as it makes the commit. */
  readonly version: bigint
  /** The ID of the coordinator's store that assigns the version, because two stores can assign the same version. */
  readonly storeId: string
}

/**
 * Returns the version of the group's state that the database records with its page commits.
 * @param conn - The connection that holds the database image.
 * @returns The version, or null when the database records none for its group.
 * @throws `SirannonError` with `INTERNAL_SCHEMA_ERROR` when the stored version is malformed.
 * @internal
 */
export async function selectPageCommitVersion(conn: SQLiteConnection): Promise<PageCommitVersion | null> {
  const raw = await selectMetaValue(conn, PAGE_COMMIT_VERSION_META_KEY)
  if (raw === null) return null
  let parsed: unknown
  try {
    parsed = JSON.parse(raw)
  } catch {
    throw new SirannonError('The database holds a page commit version that is not JSON', 'INTERNAL_SCHEMA_ERROR')
  }
  const result = v.safeParse(storedVersion, parsed)
  if (!result.success)
    throw new SirannonError('The database holds a malformed page commit version', 'INTERNAL_SCHEMA_ERROR')
  return { version: BigInt(result.output.version), storeId: result.output.storeId }
}

/**
 * Stores the version of the group's state in the transaction of a page commit.
 * @param tx - The primary's transaction.
 * @param recorded - The version that the primary holds and the ID of the coordinator's store that assigns it.
 * @returns A promise that settles once SQLite stores the version.
 * @internal
 */
export async function upsertPageCommitVersion(tx: SQLiteConnection, recorded: PageCommitVersion): Promise<void> {
  const { version, storeId } = recorded
  await upsertMetaValue(tx, PAGE_COMMIT_VERSION_META_KEY, JSON.stringify({ version: String(version), storeId }))
}

/**
 * Deletes the version that the database records, because the versions of one group have no relation to another's.
 * @param tx - The transaction that prepares a new group.
 * @returns A promise that settles once SQLite deletes the version.
 * @internal
 */
export async function deletePageCommitVersion(tx: SQLiteConnection): Promise<void> {
  await deleteMetaValue(tx, PAGE_COMMIT_VERSION_META_KEY)
}
