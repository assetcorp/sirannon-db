import type { ChangeLogGap } from '../cdc/change-log-gaps.js'
import type { SQLiteConnection } from '../driver/types.js'
import { SirannonError } from '../errors.js'
import { META_TABLE } from '../internal-tables.js'
import { selectMetaValue, upsertMetaValue } from './meta-table.js'
import { selectTableExists } from './sqlite-catalog.js'

const CHANGE_LOG_GAPS_META_KEY = 'change_log_gaps'
const STORED_SEQUENCE = /^(0|[1-9][0-9]{0,18})$/

/**
 * The primary term that assigns the newest sequences of a change log, and the sequences that primaries skip.
 *
 * @internal
 */
export interface ChangeLogTerm {
  /** The primary term. */
  readonly term: bigint
  /** Identifies the group and the coordinator's store that number the term. */
  readonly group: string
  /** The skipped ranges, in ascending order. */
  readonly gaps: readonly ChangeLogGap[]
}

/**
 * Returns the primary term that assigns the newest sequences of the change log.
 *
 * @param conn - The connection to read through.
 * @returns The term and the gaps, or null when the database records none.
 * @throws `SirannonError` with `INTERNAL_SCHEMA_ERROR` when the stored value is malformed.
 * @internal
 */
export async function selectChangeLogTerm(conn: SQLiteConnection): Promise<ChangeLogTerm | null> {
  if (!(await selectTableExists(conn, META_TABLE))) return null
  const raw = await selectMetaValue(conn, CHANGE_LOG_GAPS_META_KEY)
  if (raw === null) return null
  const recorded = parseTerm(raw)
  if (recorded === null) throw new SirannonError('The change log gaps are malformed', 'INTERNAL_SCHEMA_ERROR')
  return recorded
}

/**
 * Records the primary term that assigns the next sequences, in the transaction of that term's first commit.
 *
 * @param tx - The primary's transaction.
 * @param recorded - The term and every gap to keep.
 * @returns A promise that settles once SQLite stores the value.
 * @internal
 */
export async function upsertChangeLogTerm(tx: SQLiteConnection, recorded: ChangeLogTerm): Promise<void> {
  const gaps = recorded.gaps.map(gap => ({ after: String(gap.after), through: String(gap.through) }))
  const value = JSON.stringify({ term: String(recorded.term), group: recorded.group, gaps })
  await upsertMetaValue(tx, CHANGE_LOG_GAPS_META_KEY, value)
}

function parseTerm(raw: string): ChangeLogTerm | null {
  let stored: unknown
  try {
    stored = JSON.parse(raw)
  } catch {
    return null
  }
  const term = storedSequence(stored, 'term')
  const group = field(stored, 'group')
  const entries = field(stored, 'gaps')
  if (term === null || typeof group !== 'string' || !Array.isArray(entries)) return null
  const gaps: ChangeLogGap[] = []
  for (const entry of entries) {
    const after = storedSequence(entry, 'after')
    const through = storedSequence(entry, 'through')
    if (after === null || through === null) return null
    gaps.push({ after, through })
  }
  return { term, group, gaps }
}

function field(stored: unknown, key: string): unknown {
  return typeof stored === 'object' && stored !== null ? Reflect.get(stored, key) : undefined
}

function storedSequence(stored: unknown, key: string): bigint | null {
  const value = field(stored, key)
  return typeof value === 'string' && STORED_SEQUENCE.test(value) ? BigInt(value) : null
}
