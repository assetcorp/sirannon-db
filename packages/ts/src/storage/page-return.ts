import { setTimeout as delay } from 'node:timers/promises'
import type { NativePages } from './native-pages.js'
import type { PageFetcher } from './page-fetcher.js'

const ROUND_BYTES = 32 * 1024 * 1024
const ROUND_TRIES = 4
const FIRST_RETRY_DELAY_MS = 500

async function fetchRound(fetcher: PageFetcher, pages: Uint32Array, cancelled: () => boolean): Promise<void> {
  for (let attempt = 1; ; attempt++) {
    try {
      return await fetcher.start(pages)
    } catch (err) {
      if (attempt === ROUND_TRIES || cancelled()) throw err
      await delay(FIRST_RETRY_DELAY_MS * 2 ** attempt)
    }
  }
}

/**
 * Fetches every absent page of a database, 32 MiB at a time. The caller keeps Sirannon from removing pages during the
 * call.
 *
 * @param native - The native layer that holds the pages.
 * @param fetcher - Fetches the pages from the store.
 * @param cancelled - Returns `true` once the fetch has to stop, after which some pages can be absent.
 * @internal
 */
export async function fetchAbsentPages(
  native: NativePages,
  fetcher: PageFetcher,
  cancelled: () => boolean,
): Promise<void> {
  const { pageSize } = native.status()
  if (pageSize === 0) return
  let from = 1
  while (!cancelled()) {
    const pages = native.findAbsent(from, ROUND_BYTES / pageSize)
    const last = pages.at(-1)
    if (last === undefined) return
    await fetchRound(fetcher, pages, cancelled)
    from = last + 1
  }
}
