import { withoutLeadingComments } from '../sql-statement-start.js'

const COMMENT_PATTERN = String.raw`(?:\s|--[^\n]*(?:\n|$)|\/\*(?:[^*]|\*(?!\/))*\*\/)`
const DDL_PREFIX_RE = new RegExp(
  `^(?:(?:CREATE|ALTER|DROP)${COMMENT_PATTERN}+TABLE|(?:CREATE|DROP)${COMMENT_PATTERN}+(?:UNIQUE${COMMENT_PATTERN}+)?INDEX)\\b`,
  'i',
)

/**
 * Returns whether a statement can change the columns or unique keys of a watched table or remove it, so that the change-capture triggers have to be checked after it.
 *
 * @param sql - The statement, which can open with whitespace and comments.
 * @returns `true` for `CREATE TABLE`, every form of `ALTER TABLE`, `DROP TABLE`, `CREATE INDEX`, `CREATE UNIQUE INDEX`, and `DROP INDEX`.
 */
export function isCdcRelevantDdl(sql: string): boolean {
  return DDL_PREFIX_RE.test(withoutLeadingComments(sql))
}
