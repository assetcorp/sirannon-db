import * as v from 'valibot'
import type { SQLiteConnection } from '../driver/types.js'
import { SirannonError } from '../errors.js'
import { selectMetaValue, upsertMetaValue } from './meta-table.js'

const PAGE_COMMIT_HOLDS_META_KEY = 'page_commit_holds'
const commitId = v.nullable(v.pipe(v.string(), v.regex(/^[0-9a-f]{32}$/)))
const storedHolds = v.record(
  v.pipe(v.string(), v.minLength(1), v.maxLength(256)),
  v.object({ installId: commitId, lowId: commitId, highId: commitId }),
)

/**
 * The commits that one group member can still name, which a trim of the page history keeps.
 * @internal
 */
export interface PageCommitHold {
  /** The commit at which the member's file starts, which its installation receipt names. */
  installId: string | null
  /** The oldest commit that the member can hold. */
  lowId: string | null
  /** The newest commit that the member can hold, or null while the member follows the primary. */
  highId: string | null
}

/**
 * Returns every member's hold on the page history, which the primary keeps in the replicated database so that each
 * later primary keeps the same commits.
 * @param conn - The primary's transaction.
 * @returns The hold of each member, keyed by node ID, with each commit ID in hexadecimal.
 * @throws `SirannonError` with `INTERNAL_SCHEMA_ERROR` when the stored holds are malformed.
 * @internal
 */
export async function selectPageCommitHolds(conn: SQLiteConnection): Promise<Map<string, PageCommitHold>> {
  const raw = await selectMetaValue(conn, PAGE_COMMIT_HOLDS_META_KEY)
  if (raw === null) return new Map()
  let parsed: unknown
  try {
    parsed = JSON.parse(raw)
  } catch {
    throw new SirannonError('The stored page commit holds are not JSON', 'INTERNAL_SCHEMA_ERROR')
  }
  const result = v.safeParse(storedHolds, parsed)
  if (!result.success) throw new SirannonError('The stored page commit holds are malformed', 'INTERNAL_SCHEMA_ERROR')
  return new Map(Object.entries(result.output))
}

/**
 * Replaces every member's hold on the page history.
 * @param conn - The primary's transaction.
 * @param holds - The hold of each member, keyed by node ID.
 * @internal
 */
export async function upsertPageCommitHolds(
  conn: SQLiteConnection,
  holds: ReadonlyMap<string, PageCommitHold>,
): Promise<void> {
  await upsertMetaValue(conn, PAGE_COMMIT_HOLDS_META_KEY, JSON.stringify(Object.fromEntries(holds)))
}
