/**
 * The operations that close every connection of an open database to replace or convert its file.
 *
 * @internal
 */
export type FileReplacement = 'key change' | 'compaction' | 'snapshot installation' | 'storage move'
