/**
 * The size of a database before and after {@link DatabaseEncryption.compact} replaced its file.
 *
 * @public
 */
export interface CompactionResult {
  /** The database's page count multiplied by its page size when the copy started. */
  bytesBefore: number
  /** The same product for the new file once it replaced the original. */
  bytesAfter: number
}
