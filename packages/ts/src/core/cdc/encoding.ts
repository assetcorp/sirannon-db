export const BLOB_TAG = '__sirannon_blob'
export const INT_TAG = '__sirannon_int'

export const SAFE_INT_BOUND_TEXT = '9007199254740991'
const SAFE_INT_BOUND = 9007199254740991n
const HEX_BYTES_RE = /^[0-9a-fA-F]*$/
const INT_PAYLOAD_RE = /^-?\d{1,19}$/
const MILLISECONDS_PER_SECOND = 1000

/**
 * Converts a stored `changed_at` value into the whole milliseconds of a change event's `timestamp`.
 *
 * @param changedAt - Seconds since the Unix epoch, as the change log and the staging table store them.
 * @returns Whole milliseconds since the Unix epoch.
 */
export function changedAtToEventTimestamp(changedAt: number): number {
  return Math.round(changedAt * MILLISECONDS_PER_SECOND)
}

/**
 * Converts a change event's `timestamp` in milliseconds into a `changed_at` value in seconds.
 *
 * @param timestamp - Milliseconds since the Unix epoch.
 * @returns Seconds since the Unix epoch, as the staging table stores them.
 */
export function eventTimestampToChangedAt(timestamp: number): number {
  return timestamp / MILLISECONDS_PER_SECOND
}

export function encodeTaggedValues(value: unknown): unknown {
  if (typeof value === 'bigint' || isBinaryValue(value)) {
    return encodeTaggedLeaf(value)
  }
  if (value === null || typeof value !== 'object') return value
  if (Array.isArray(value)) {
    return value.map(encodeTaggedValues)
  }
  if (typeof (value as { toJSON?: unknown }).toJSON === 'function') {
    return value
  }
  const obj = value as Record<string, unknown>
  const out: Record<string, unknown> = {}
  for (const k of Object.keys(obj)) {
    setOwnValue(out, k, encodeTaggedValues(obj[k]))
  }
  return out
}

/**
 * Returns whether a JSON value is a tagged integer or a tagged BLOB with a valid payload.
 *
 * @param value - The parsed JSON value.
 * @returns `true` for a valid envelope.
 * @internal
 */
export function isTaggedValue(value: unknown): boolean {
  if (value === null || typeof value !== 'object' || Array.isArray(value)) return false
  const [entry, ...others] = Object.entries(value)
  if (entry === undefined || others.length > 0) return false
  const [tag, payload] = entry
  if (typeof payload !== 'string') return false
  if (tag === INT_TAG) return INT_PAYLOAD_RE.test(payload)
  return tag === BLOB_TAG && payload.length % 2 === 0 && HEX_BYTES_RE.test(payload)
}

/**
 * Sets one property of an object, `__proto__` included, as an ordinary property of the object.
 *
 * @param target - The object to change.
 * @param key - The property's key.
 * @param value - The value to store.
 * @internal
 */
export function setOwnValue(target: Record<string, unknown>, key: string, value: unknown): void {
  if (key === '__proto__') {
    Object.defineProperty(target, key, { value, enumerable: true, writable: true, configurable: true })
    return
  }
  target[key] = value
}

function encodeTaggedLeaf(value: unknown): unknown {
  if (typeof value === 'bigint') {
    if (value >= -SAFE_INT_BOUND && value <= SAFE_INT_BOUND) {
      return Number(value)
    }
    return { [INT_TAG]: value.toString() }
  }
  if (isBinaryValue(value)) {
    return { [BLOB_TAG]: encodeHexBytes(value) }
  }
  return value
}

/**
 * Encodes each bigint and binary cell in place, in rows that Sirannon builds
 * for a single response.
 *
 * Pass only rows that this one response references. Every change subscriber
 * receives the same change event object, so encoding its rows in place would
 * alter the rows that every other subscriber receives.
 *
 * @param rows - The rows to encode, which this function modifies.
 * @returns The same rows, with each bigint and binary cell encoded.
 */
export function encodeWireRowsInPlace(rows: unknown[]): unknown[] {
  for (let i = 0; i < rows.length; i++) {
    const row = rows[i]
    if (row === null || typeof row !== 'object') continue
    const obj = row as Record<string, unknown>
    for (const k of Object.keys(obj)) {
      const cell = obj[k]
      if (typeof cell === 'bigint' || (typeof cell === 'object' && cell !== null && isBinaryValue(cell))) {
        setOwnValue(obj, k, encodeTaggedLeaf(cell))
      }
    }
  }
  return rows
}

/**
 * Encodes each bigint and binary value in place, in rows of values that Sirannon builds for a single response.
 *
 * @param rows - The rows, each an array of values in column order, which this function modifies.
 * @returns The same rows, with each bigint and binary value encoded.
 */
export function encodeWireArrayRowsInPlace(rows: unknown[][]): unknown[][] {
  for (const row of rows) {
    for (let index = 0; index < row.length; index++) {
      const cell = row[index]
      if (typeof cell === 'bigint' || (typeof cell === 'object' && cell !== null && isBinaryValue(cell))) {
        row[index] = encodeTaggedLeaf(cell)
      }
    }
  }
  return rows
}

export function decodeTaggedValues(value: unknown): unknown {
  if (value === null || typeof value !== 'object') return value
  if (isBinaryValue(value)) return value
  if (Array.isArray(value)) {
    return value.map(decodeTaggedValues)
  }
  const obj = value as Record<string, unknown>
  const keys = Object.keys(obj)
  if (keys.length === 1) {
    const tag = keys[0]
    const tagValue = obj[tag]
    if (tag === BLOB_TAG && typeof tagValue === 'string') {
      return decodeHexBytes(tagValue)
    }
    if (tag === INT_TAG && typeof tagValue === 'string') {
      if (!INT_PAYLOAD_RE.test(tagValue)) {
        throw new Error('Invalid tagged integer payload')
      }
      return BigInt(tagValue)
    }
  }
  const out: Record<string, unknown> = {}
  for (const k of keys) {
    setOwnValue(out, k, decodeTaggedValues(obj[k]))
  }
  return out
}

/**
 * Decodes each tagged integer and binary cell in place, in rows that the client parsed from a single response.
 *
 * A row that is itself one tagged value, and an entry that is not a row object, decode as
 * {@link decodeTaggedValues} decodes them.
 *
 * @param rows - The rows that one response carried, which this function modifies.
 * @returns The same rows with each tagged cell decoded, or a decoded copy when `rows` is not an array.
 */
export function decodeWireRowsInPlace(rows: unknown): unknown {
  if (!Array.isArray(rows)) return decodeTaggedValues(rows)
  for (let i = 0; i < rows.length; i++) {
    const row = rows[i]
    if (row === null || typeof row !== 'object' || Array.isArray(row)) {
      rows[i] = decodeTaggedValues(row)
      continue
    }
    const obj = row as Record<string, unknown>
    const keys = Object.keys(obj)
    if (keys.length === 1 && (keys[0] === BLOB_TAG || keys[0] === INT_TAG)) {
      rows[i] = decodeTaggedValues(row)
      continue
    }
    for (const k of keys) {
      const cell = obj[k]
      if (cell !== null && typeof cell === 'object') setOwnValue(obj, k, decodeTaggedValues(cell))
    }
  }
  return rows
}

function isBinaryValue(value: unknown): value is Uint8Array | Buffer {
  return value instanceof Uint8Array || (typeof Buffer !== 'undefined' && Buffer.isBuffer(value))
}

function encodeHexBytes(bytes: Uint8Array | Buffer): string {
  if (typeof Buffer !== 'undefined') {
    return Buffer.from(bytes).toString('hex').toUpperCase()
  }
  let hex = ''
  for (const byte of bytes) {
    hex += byte.toString(16).padStart(2, '0')
  }
  return hex.toUpperCase()
}

function decodeHexBytes(hex: string): Uint8Array | Buffer {
  if (hex.length % 2 !== 0 || !HEX_BYTES_RE.test(hex)) {
    throw new Error('Invalid CDC BLOB hex payload')
  }

  if (typeof Buffer !== 'undefined') {
    return Buffer.from(hex, 'hex')
  }

  const bytes = new Uint8Array(hex.length / 2)
  for (let i = 0; i < hex.length; i += 2) {
    const byte = Number.parseInt(hex.slice(i, i + 2), 16)
    if (Number.isNaN(byte)) {
      throw new Error('Invalid CDC BLOB hex payload')
    }
    bytes[i / 2] = byte
  }
  return bytes
}
