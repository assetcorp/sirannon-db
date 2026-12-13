import { fork, spawn } from 'node:child_process'
import { randomInt } from 'node:crypto'
import { once } from 'node:events'
import { setTimeout as delay } from 'node:timers/promises'
import { fileURLToPath } from 'node:url'
import { executeOnce } from '../packages/ts/dist/replication/index.mjs'

export const voters = ['east', 'north', 'west']
export const recovery = process.argv.includes('--recovery')
const smoke = process.argv.includes('--smoke')
const active = smoke ? 24 : 333
const healthy = smoke ? 600 : 12_000
const requests = recovery ? healthy + (smoke ? 3600 : 12_000) : 0
const retryable = new Set([
  'STALE_PRIMARY',
  'AUTHORITY_LOST',
  'NODE_NOT_IN_SYNC',
  'WRITE_CONCERN_ERROR',
  'WRITE_OVERLOADED',
  'NO_SAFE_PRIMARY',
  'READ_CONCERN_ERROR',
  'NOT_PRIMARY',
])

function indexFor(position) {
  return (position * 137 + Math.floor(position / active)) % active
}

const expected = new Map()
for (let position = 0; position < requests; position += 3) {
  const index = indexFor(position)
  const list = expected.get(index) ?? []
  list.push(position)
  expected.set(index, list)
}

export function seed(index) {
  if (!recovery || index >= active) return []
  return [
    { sql: 'CREATE TABLE entries(id INTEGER PRIMARY KEY, quantity INTEGER NOT NULL)' },
    {
      sql: 'INSERT INTO entries WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i < 500) SELECT -i, ? FROM n',
      params: [index],
    },
  ]
}

export function verifyTraffic(reader, index, path) {
  if (!recovery || index >= active) return []
  const rows = reader.prepare('SELECT id, quantity FROM entries ORDER BY id').all()
  const writes = expected.get(index) ?? []
  if (rows.length !== 500 + writes.length) {
    const found = new Set(rows.map(row => row.id))
    throw new Error(
      `${path} has ${rows.length} of ${500 + writes.length} rows, missing ${writes.filter(id => !found.has(id))}`,
    )
  }
  for (const [offset, row] of rows.entries()) {
    const id = offset < 500 ? offset - 500 : writes[offset - 500]
    if (row.id !== id || row.quantity !== (offset < 500 ? index : 1))
      throw new Error(`Incorrect row ${id} in database ${index}`)
  }
  return writes.map(id => `entry-${id}`)
}

export async function serve(pool, nodeId, position) {
  const index = indexFor(position)
  const id = `orders-${index}`
  const target = pool.groupState(id)?.currentPrimary?.nodeId
  if (target !== nodeId) return { target, retry: 'route' }
  let serving
  try {
    return await pool.withDatabase(id, async (engine, database) => {
      serving = engine
      if (!engine.status().health.canWrite) return { retry: 'election' }
      if (position % 3 === 0) {
        await executeOnce(
          engine,
          {
            scope: id,
            requestId: `entry-${position}`,
            sql: 'INSERT INTO entries VALUES(?, 1) ON CONFLICT(id) DO UPDATE SET quantity=quantity+1',
            params: [position],
          },
          { writeConcern: { level: 'majority', timeoutMs: 5000 } },
        )
      } else {
        const [row] = await database.query('SELECT quantity FROM entries WHERE id = ?', [-(position % 500) - 1])
        if (row?.quantity !== index) throw new Error(`Wrong database for request ${position}`)
      }
      return { nodeId }
    })
  } catch (error) {
    if (error.code === 'TOPOLOGY_ERROR' && serving) {
      const current = serving.status().coordinator?.currentPrimary?.nodeId
      if (current && current !== nodeId) return { target: current, retry: error.code }
    }
    if (!retryable.has(error.code)) throw error
    return { retry: error.code }
  }
}

export function launch(args) {
  const script = new URL('./hosted.mjs', import.meta.url)
  const child = process.argv.includes('--isolate')
    ? spawn(
        'systemd-run',
        [
          '--user',
          '--scope',
          '--quiet',
          '-p',
          'MemoryMax=2G',
          '-p',
          'MemorySwapMax=0',
          '-p',
          'CPUQuota=200%',
          process.execPath,
          fileURLToPath(script),
          ...args,
        ],
        { stdio: ['ignore', 'inherit', 'inherit', 'ipc'] },
      )
    : fork(script, args)
  const pending = new Map()
  let serial = 0
  child.on('message', reply => pending.get(reply.serial)?.(reply))
  child.once('exit', (code, signal) => {
    for (const finish of pending.values()) finish({ error: `Voter exited with ${signal ?? code}` })
  })
  child.on('error', error => {
    for (const finish of pending.values()) finish({ error: error.message })
  })
  child.request = request =>
    new Promise((resolve, reject) => {
      const number = ++serial
      function finish(reply) {
        if (!pending.delete(number)) return
        clearTimeout(timer)
        if (reply.error) reject(new Error(reply.error))
        else resolve(reply)
      }
      const timer = setTimeout(
        () => finish({ error: `Voter timed out during ${request.action}` }),
        request.action === 'close' ? 900_000 : 360_000,
      )
      pending.set(number, finish)
      if (!child.connected) return finish({ error: 'The voter has disconnected' })
      child.send({ ...request, serial: number }, error => {
        if (error) finish({ error: error.message })
      })
    })
  return child
}

export async function mixed(children, restart) {
  let stopped
  let failure
  const routes = new Map()
  const retries = {}
  const timedOutWrites = new Set()
  const latency = []
  let outstanding = 0
  let peak = 0
  let confirmed = 0
  let duringOutage = 0
  let promoted = 0
  let outageStarted
  let firstPromotionWriteMs
  const start = performance.now()
  async function issue(position) {
    const index = indexFor(position)
    const scheduled = start + position * 10
    let pause = 50
    let target = routes.get(index) ?? 1
    const previous = routes.get(index)
    for (;;) {
      if (performance.now() - scheduled > 180_000)
        throw new Error(`Request ${position} to orders-${index} did not finish on ${voters[target]}`)
      if (children[target] === stopped) target = 1
      const child = children[target]
      const reply = await child.request({ action: 'request', position }).catch(error => {
        if (child === stopped) return { retry: 'lost reply' }
        throw error
      })
      if (!reply.retry) {
        routes.set(index, target)
        latency.push(performance.now() - scheduled)
        if (position % 3 === 0) {
          confirmed++
          if (position >= healthy && children[0] === stopped && child !== stopped) {
            duringOutage++
            if (previous === 0) {
              promoted++
              firstPromotionWriteMs ??= Math.ceil(performance.now() - outageStarted)
            }
          }
        }
        return
      }
      const next = voters.indexOf(reply.target)
      if (next >= 0 && children[next] !== stopped && target !== next) {
        routes.set(index, next)
        target = next
        continue
      }
      retries[reply.retry] = (retries[reply.retry] ?? 0) + 1
      if (reply.retry === 'WRITE_CONCERN_ERROR') timedOutWrites.add(position)
      await delay(randomInt(1, pause + 1))
      pause = Math.min(2000, pause * 2)
    }
  }
  function report(action, count) {
    latency.sort((a, b) => a - b)
    console.log(
      JSON.stringify({
        action,
        count,
        elapsedMs: Math.round(performance.now() - start),
        completed: latency.length,
        confirmed,
        duringOutage,
        promoted,
        firstPromotionWriteMs,
        timedOutWrites: timedOutWrites.size,
        retries,
        outstanding,
        peak,
        p99Ms: Math.ceil(latency[Math.floor(latency.length * 0.99)]),
      }),
    )
  }
  let restarting
  for (let position = 0; position < requests; position++) {
    await delay(Math.max(0, start + position * 10 - performance.now()))
    if (failure) throw failure
    if (position === healthy) {
      report('healthy', position)
      stopped = children[0]
      const exited = once(stopped, 'exit')
      outageStarted = performance.now()
      stopped.kill('SIGKILL')
      await exited
    }
    if (position === healthy + (smoke ? 2400 : 8000)) {
      report('outage', position)
      restarting = restart().catch(error => {
        failure = error
      })
    }
    outstanding++
    peak = Math.max(peak, outstanding)
    void issue(position)
      .catch(error => {
        failure ??= error
      })
      .finally(() => {
        outstanding--
      })
  }
  await restarting
  while (outstanding && !failure) await delay(50)
  if (failure) throw failure
  report('mixed', requests)
  if (!duringOutage || !promoted || latency.length !== requests)
    throw new Error('The remaining voters did not take over')
}
