/**
 * The operations that replace a database file with a new copy while the database stays open.
 *
 * @internal
 */
export type FileReplacement = 'key change' | 'compaction' | 'snapshot installation'
