import { withoutLeadingComments } from '../sql-statement-start.js'

const DDL_PREFIX_RE = /^(CREATE\s+TABLE|ALTER\s+TABLE|DROP\s+TABLE|CREATE\s+(?:UNIQUE\s+)?INDEX|DROP\s+INDEX)\b/i

/**
 * Returns whether a statement can change the columns or unique keys of a watched table or remove it, so that the change-capture triggers have to be checked after it.
 *
 * @param sql - The statement, which can open with whitespace and comments.
 * @returns `true` for `CREATE TABLE`, every form of `ALTER TABLE`, `DROP TABLE`, `CREATE INDEX`, `CREATE UNIQUE INDEX`, and `DROP INDEX`.
 */
export function isCdcRelevantDdl(sql: string): boolean {
  return DDL_PREFIX_RE.test(withoutLeadingComments(sql))
}
