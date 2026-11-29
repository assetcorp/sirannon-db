import { readdirSync } from 'node:fs'
import { setTimeout as delay } from 'node:timers/promises'
import { Worker, workerData } from 'node:worker_threads'
import { register } from 'tsx/esm/api'

const WORKER_GENERATIONS = 6
const SETTLE_SAMPLES = 50
const SETTLE_SAMPLE_INTERVAL_MS = 10

async function settledThreadCount() {
  let fewest = Number.POSITIVE_INFINITY
  for (let sample = 0; sample < SETTLE_SAMPLES; sample++) {
    fewest = Math.min(fewest, readdirSync('/proc/self/task').length)
    await delay(SETTLE_SAMPLE_INTERVAL_MS)
  }
  return fewest
}

if (workerData) {
  register()
  const { Sirannon } = await import(workerData.core)
  const { betterSqlite3 } = await import(workerData.driver)
  const sirannon = new Sirannon({
    driver: betterSqlite3({ executionTimeouts: true, sqliteBindingPath: workerData.binding }),
  })
  try {
    const db = await sirannon.open('ledger', ':memory:')
    await db.execute('CREATE TABLE ledger (id INTEGER)', [], { executionTimeoutMs: 1000 })
  } finally {
    await sirannon.shutdown()
  }
} else {
  const [core, driver, binding] = process.argv.slice(2)
  const counts = []
  for (let generation = 0; generation < WORKER_GENERATIONS; generation++) {
    const worker = new Worker(new URL(import.meta.url), { workerData: { core, driver, binding } })
    await new Promise((resolve, reject) => {
      worker.on('error', reject)
      worker.on('exit', code => (code === 0 ? resolve() : reject(new Error(`Worker exited with ${code}`))))
    })
    counts.push(await settledThreadCount())
  }
  process.stdout.write(JSON.stringify(counts))
}
