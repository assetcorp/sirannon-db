import { execFile } from 'node:child_process'
import { fileURLToPath } from 'node:url'
import { promisify } from 'node:util'
import { describe, expect, it } from 'vitest'
import { builtSirannonSqliteBindingPath, SIRANNON_SQLITE_REQUIRED } from '../../helpers/sirannon-sqlite.js'

const binding = builtSirannonSqliteBindingPath()
const executeFile = promisify(execFile)

describe.skipIf(process.platform !== 'linux' || (binding === null && !SIRANNON_SQLITE_REQUIRED))(
  'an application that replaces workers using execution time limits',
  () => {
    it('releases the native watchdog when each worker shuts its registry down', async () => {
      expect(binding).not.toBeNull()
      const { stdout } = await executeFile(process.execPath, [
        fileURLToPath(new URL('./worker-lifetime.mjs', import.meta.url)),
        new URL('../../../core/index.ts', import.meta.url).href,
        new URL('../../../drivers/better-sqlite3/index.ts', import.meta.url).href,
        binding ?? '',
      ])
      const counts: number[] = JSON.parse(stdout)
      expect(counts).toHaveLength(6)
      expect(counts.slice(1)).toEqual(Array(5).fill(counts[0]))
    })
  },
)
