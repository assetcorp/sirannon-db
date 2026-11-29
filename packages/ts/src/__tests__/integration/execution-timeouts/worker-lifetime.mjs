import { readdirSync } from 'node:fs'
import { Worker, workerData } from 'node:worker_threads'
import { register } from 'tsx/esm/api'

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
  for (let generation = 0; generation < 6; generation++) {
    const worker = new Worker(new URL(import.meta.url), { workerData: { core, driver, binding } })
    await new Promise((resolve, reject) => {
      worker.on('error', reject)
      worker.on('exit', code => (code === 0 ? resolve() : reject(new Error(`Worker exited with ${code}`))))
    })
    counts.push(readdirSync('/proc/self/task').length)
  }
  process.stdout.write(JSON.stringify(counts))
}
