import * as v8 from 'node:v8'

const GLOBAL_LIMIT_BUFFER_ACCOUNTING_FLAG = '--external-memory-accounted-in-global-limit'
const MINOR_VERSIONS_PER_MAJOR = 100
const FIRST_V8_WITH_GLOBAL_LIMIT_BUFFER_ACCOUNTING_FLAG = 13 * MINOR_VERSIONS_PER_MAJOR
const LAST_V8_WITH_GLOBAL_LIMIT_BUFFER_ACCOUNTING_FLAG = 14 * MINOR_VERSIONS_PER_MAJOR + 7

let applied = false

function v8Version(): number | undefined {
  const [major, minor] = (process.versions.v8 ?? '').split('.').map(part => Number.parseInt(part, 10))
  if (major === undefined || minor === undefined || Number.isNaN(major) || Number.isNaN(minor)) return undefined
  return major * MINOR_VERSIONS_PER_MAJOR + minor
}

/**
 * Makes the JavaScript engine count buffer memory against its whole-heap limit, so that the page buffers which
 * replication allocates for every commit stop starting full garbage collections while the heap is still small.
 *
 * V8 13.0 to 14.7, which Node 24 to 26 carry, subtract buffer memory from the space that the engine keeps for
 * long-lived objects. Those versions offer the behaviour of V8 14.8 and later behind a setting that is off by default.
 * The function turns that setting on once per process, and does nothing on any other engine version.
 * @internal
 */
export function countBufferMemoryInGlobalHeapLimit(): void {
  if (applied) return
  applied = true
  const version = v8Version()
  if (version === undefined || typeof v8.setFlagsFromString !== 'function') return
  if (version < FIRST_V8_WITH_GLOBAL_LIMIT_BUFFER_ACCOUNTING_FLAG) return
  if (version > LAST_V8_WITH_GLOBAL_LIMIT_BUFFER_ACCOUNTING_FLAG) return
  try {
    v8.setFlagsFromString(GLOBAL_LIMIT_BUFFER_ACCOUNTING_FLAG)
  } catch {
    return
  }
}
