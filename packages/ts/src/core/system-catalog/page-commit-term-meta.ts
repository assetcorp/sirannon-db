import * as v from 'valibot'
import type { SQLiteConnection } from '../driver/types.js'
import { SirannonError } from '../errors.js'
import { deleteMetaValue, selectMetaValue, upsertMetaValue } from './meta-table.js'

const PAGE_COMMIT_TERM_META_KEY = 'page_commit_term'
const storedTerm = v.object({
  term: v.pipe(v.string(), v.regex(/^(0|[1-9][0-9]{0,18})$/)),
  storeId: v.pipe(v.string(), v.minLength(1), v.maxLength(256)),
})

/**
 * The primary term of the latest page commit in a database.
 * @internal
 */
export interface PageCommitTerm {
  /** The term of the primary that makes the commit. */
  readonly term: bigint
  /** The ID of the coordinator's store that assigns the term, because a restored store can assign the same term twice. */
  readonly storeId: string
}

/**
 * Returns the primary term of the latest page commit in the database.
 * @param conn - The connection that holds the database image.
 * @returns The term, or null when the database records none for its group.
 * @throws `SirannonError` with `INTERNAL_SCHEMA_ERROR` when the stored term is malformed.
 * @internal
 */
export async function selectPageCommitTerm(conn: SQLiteConnection): Promise<PageCommitTerm | null> {
  const raw = await selectMetaValue(conn, PAGE_COMMIT_TERM_META_KEY)
  if (raw === null) return null
  let parsed: unknown
  try {
    parsed = JSON.parse(raw)
  } catch {
    throw new SirannonError('The database holds a page commit term that is not JSON', 'INTERNAL_SCHEMA_ERROR')
  }
  const result = v.safeParse(storedTerm, parsed)
  if (!result.success)
    throw new SirannonError('The database holds a malformed page commit term', 'INTERNAL_SCHEMA_ERROR')
  return { term: BigInt(result.output.term), storeId: result.output.storeId }
}

/**
 * Stores the primary's term in the transaction of a page commit.
 * @param tx - The primary's transaction.
 * @param term - The primary's term and the ID of the coordinator's store that assigns it.
 * @returns A promise that settles once SQLite stores the term.
 * @internal
 */
export async function upsertPageCommitTerm(tx: SQLiteConnection, { term, storeId }: PageCommitTerm): Promise<void> {
  await upsertMetaValue(tx, PAGE_COMMIT_TERM_META_KEY, JSON.stringify({ term: String(term), storeId }))
}

/**
 * Deletes the primary term that the database records, because the terms of one group have no relation to another's.
 * @param tx - The transaction that prepares a new group.
 * @returns A promise that settles once SQLite deletes the term.
 * @internal
 */
export async function deletePageCommitTerm(tx: SQLiteConnection): Promise<void> {
  await deleteMetaValue(tx, PAGE_COMMIT_TERM_META_KEY)
}
