const BASE64_ALPHABET = 'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/'
const BASE64_CHUNK_BYTES = 3 * 256
const BASE64_PADDING = '='.charCodeAt(0)

function base64(bytes: Uint8Array): string {
  let encoded = ''
  for (let start = 0; start < bytes.length; start += BASE64_CHUNK_BYTES) {
    const end = Math.min(start + BASE64_CHUNK_BYTES, bytes.length)
    const codes: number[] = []
    for (let i = start; i < end; i += 3) {
      const bits = (bytes[i] << 16) | ((bytes[i + 1] ?? 0) << 8) | (bytes[i + 2] ?? 0)
      codes.push(
        BASE64_ALPHABET.charCodeAt(bits >>> 18),
        BASE64_ALPHABET.charCodeAt((bits >>> 12) & 63),
        i + 1 < end ? BASE64_ALPHABET.charCodeAt((bits >>> 6) & 63) : BASE64_PADDING,
        i + 2 < end ? BASE64_ALPHABET.charCodeAt(bits & 63) : BASE64_PADDING,
      )
    }
    encoded += String.fromCharCode(...codes)
  }
  return encoded
}

export function canonicaliseForChecksum(value: unknown): string {
  return canonicaliseValue(value)
}

function canonicaliseValue(v: unknown): string {
  if (v === null || v === undefined) return 'null'
  if (typeof v === 'boolean') return v ? 'true' : 'false'
  if (typeof v === 'string') return JSON.stringify(v)
  if (typeof v === 'bigint') return `{"__sint":"${v.toString()}"}`
  if (typeof v === 'number') {
    if (Number.isInteger(v)) return `{"__sint":"${v.toString()}"}`
    if (Number.isFinite(v)) return JSON.stringify(v)
    return 'null'
  }
  if (typeof v === 'object') {
    if (typeof Buffer !== 'undefined' && Buffer.isBuffer(v)) {
      return `{"__blob":"${v.toString('base64')}"}`
    }
    if (v instanceof Uint8Array) {
      const encoded = typeof Buffer === 'undefined' ? base64(v) : Buffer.from(v).toString('base64')
      return `{"__blob":"${encoded}"}`
    }
    if (Array.isArray(v)) {
      return `[${v.map(canonicaliseValue).join(',')}]`
    }
    const obj = v as Record<string, unknown>
    const parts: string[] = []
    for (const key of Object.keys(obj).sort()) {
      const val = obj[key]
      if (val === undefined) continue
      parts.push(`${JSON.stringify(key)}:${canonicaliseValue(val)}`)
    }
    return `{${parts.join(',')}}`
  }
  return 'null'
}
