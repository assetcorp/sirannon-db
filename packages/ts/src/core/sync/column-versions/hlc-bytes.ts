const ENCODED_HLC_RE = /^([0-9a-f]{12})-([0-9a-f]{4})-([\s\S]+)$/
const HLC_BYTES = 8
const HEX_BYTES = Array.from({ length: 256 }, (_, byte) => byte.toString(16).padStart(2, '0'))

/**
 * Holds a timestamp as the table of row versions stores it.
 *
 * @internal
 */
export interface StoredHlc {
  /** The wall clock and the counter as eight bytes, or the whole text of a timestamp in another form. */
  readonly value: Uint8Array | string
  /** The node ID that ends the timestamp, which is empty when `value` is the whole text. */
  readonly nodeId: string
}

/**
 * Returns a timestamp in the form that takes the least space. The bytes sort as the text does.
 *
 * @param hlc - The timestamp as text, or an empty text for a column without a version.
 * @returns The stored form.
 * @internal
 */
export function storedHlc(hlc: string): StoredHlc {
  if (hlc === '') return { value: new Uint8Array(0), nodeId: '' }
  const parts = ENCODED_HLC_RE.exec(hlc)
  if (parts === null) return { value: hlc, nodeId: '' }
  const digits = parts[1] + parts[2]
  const value = new Uint8Array(HLC_BYTES)
  for (let at = 0; at < HLC_BYTES; at++) value[at] = Number.parseInt(digits.slice(at * 2, at * 2 + 2), 16)
  return { value, nodeId: parts[3] }
}

/**
 * Returns the text of a stored timestamp.
 *
 * @param stored - The stored form.
 * @returns The text, which is empty for a column without a version.
 * @internal
 */
export function hlcText({ value, nodeId }: StoredHlc): string {
  if (typeof value === 'string') return value
  if (value.length === 0) return ''
  let digits = ''
  for (const byte of value) digits += HEX_BYTES[byte]
  return `${digits.slice(0, 12)}-${digits.slice(12)}-${nodeId}`
}
