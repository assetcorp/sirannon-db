import { execFile } from 'node:child_process'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { dirname, join } from 'node:path'
import { fileURLToPath } from 'node:url'
import { promisify } from 'node:util'
import { afterEach, beforeEach, describe, expect, it } from 'vitest'
import { binding } from './harness.js'
import { ORDERS, WAITING_PROCESS_ENV, type WaitingAction } from './waiting-process.js'

const HERE = dirname(fileURLToPath(import.meta.url))
const PACKAGE_ROOT = join(HERE, '..', '..', '..', '..')

describe.skipIf(binding === null)('a process with a query that waits for the store', () => {
  let directory = ''

  beforeEach(() => {
    directory = mkdtempSync(join(tmpdir(), 'sirannon-waiting-read-'))
  })

  afterEach(() => rmSync(directory, { recursive: true, force: true }))

  async function outputOf(action: WaitingAction): Promise<string> {
    const { stdout } = await promisify(execFile)(
      process.execPath,
      ['--import', 'tsx', join(HERE, 'waiting-process.ts'), action, directory, binding ?? ''],
      {
        cwd: PACKAGE_ROOT,
        env: { ...process.env, [WAITING_PROCESS_ENV]: '1' },
        timeout: 40_000,
        killSignal: 'SIGKILL',
      },
    )
    return stdout
  }

  it('writes a diagnostic report of every thread and then answers the query', async () => {
    const { workers, orders } = JSON.parse(await outputOf('diagnostic report'))
    expect(workers).toBeGreaterThan(0)
    expect(orders).toBe(ORDERS)
  }, 60_000)

  it('exits at once', async () => {
    expect(await outputOf('process exit')).toBe('')
  }, 60_000)
})
