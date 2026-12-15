import { fork, spawn } from 'node:child_process'
import { randomInt } from 'node:crypto'
import { once } from 'node:events'
import { setTimeout as delay } from 'node:timers/promises'
import { fileURLToPath } from 'node:url'
import { executeOnce } from '../packages/ts/dist/replication/index.mjs'
import { active, failover, leases } from './hosted-failover.mjs'

export const voters = ['east', 'north', 'west']
export const recovery = failover || process.argv.includes('--recovery')
const smoke = process.argv.includes('--smoke')
const planned = process.argv.includes('--drain')
const REQUEST_INTERVAL_MS = 10
const DRAIN_DEADLINE_MS = 120_000
const healthy = smoke ? 600 : 12_000
const outagePositions = smoke ? 2400 : 8000
const drainPositions = planned ? DRAIN_DEADLINE_MS / REQUEST_INTERVAL_MS : 0
const requests = recovery ? healthy + drainPositions + (smoke ? 3600 : 12_000) : 0
const retryable = new Set([
  'STALE_PRIMARY',
  'AUTHORITY_LOST',
  'NODE_NOT_IN_SYNC',
  'NODE_DRAINING',
  'WRITE_CONCERN_ERROR',
  'WRITE_OVERLOADED',
  'NO_SAFE_PRIMARY',
  'READ_CONCERN_ERROR',
  'NOT_PRIMARY',
])

function indexFor(position) {
  if (position >= requests) return (position - requests) / 3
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

export function verifyTraffic(reader, index, path, probes) {
  if (!recovery || index >= active) return []
  const rows = reader.prepare('SELECT id, quantity FROM entries ORDER BY id').all()
  const writes = [...(expected.get(index) ?? [])]
  if (probes?.includes(index)) writes.push(requests + index * 3)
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

const waiting = new Map()

async function waitForReplacement(pool, id, unavailable) {
  const deadline = performance.now() + 1000
  for (;;) {
    const target = pool.groupState(id)?.currentPrimary?.nodeId
    if ((target && target !== unavailable) || performance.now() >= deadline) return target
    await delay(50)
  }
}

export async function serve(pool, nodeId, position, unavailable) {
  const index = indexFor(position)
  const id = `orders-${index}`
  let target = pool.groupState(id)?.currentPrimary?.nodeId
  if (unavailable && (!target || target === unavailable)) {
    if (!waiting.has(id)) {
      waiting.set(
        id,
        waitForReplacement(pool, id, unavailable).finally(() => waiting.delete(id)),
      )
    }
    target = await waiting.get(id)
  }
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

export async function drain(node, pool, nodeId, catalogue) {
  const pending = new Set(catalogue)
  const deadline = performance.now() + DRAIN_DEADLINE_MS
  await node.setDraining(true)
  while (pending.size) {
    let checked = 0
    for (const id of pending) {
      const state = pool.groupState(id)
      const primary = state?.currentPrimary?.nodeId
      if (state?.drainingNodeIds.includes(nodeId) && primary && primary !== nodeId) pending.delete(id)
      if (++checked % 512 === 0) await delay(0)
    }
    if (performance.now() > deadline) throw new Error(`Waiting for ${pending.size} groups to drain`)
    if (pending.size) await delay(50)
  }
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
  const affected = new Set()
  const promoted = new Set()
  const recoveryTimes = new Map()
  let probes = 0
  let controller
  let drainMs
  let outageStarted
  let firstAffectedWriteMs
  let firstReplacementReplyMs
  let firstPromotionWriteMs
  const start = performance.now()
  async function issue(position) {
    const index = indexFor(position)
    const scheduled = position >= requests ? outageStarted : start + position * REQUEST_INTERVAL_MS
    const displaced = position >= healthy && affected.has(index)
    if (displaced && position % 3 === 0) firstAffectedWriteMs ??= Math.ceil(performance.now() - outageStarted)
    let pause = 50
    let target = routes.get(index) ?? 1
    for (;;) {
      if (performance.now() - scheduled > 180_000)
        throw new Error(`Request ${position} to orders-${index} did not finish on ${voters[target]}`)
      if (children[target] === stopped) target = 1
      const child = children[target]
      const unavailable = stopped && children[0] === stopped ? voters[0] : undefined
      const reply = await child.request({ action: 'request', position, unavailable }).catch(error => {
        if (child === stopped) return { retry: 'lost reply' }
        throw error
      })
      if (!reply.retry) {
        routes.set(index, target)
        latency.push(performance.now() - scheduled)
        if (displaced && target !== 0 && !restarting)
          firstReplacementReplyMs ??= Math.ceil(performance.now() - outageStarted)
        if (position % 3 === 0) {
          confirmed++
          if (position >= healthy && target !== 0 && !restarting) {
            if (children[0] === stopped) duringOutage++
            if (displaced) {
              promoted.add(index)
              const elapsed = Math.ceil(performance.now() - outageStarted)
              firstPromotionWriteMs ??= elapsed
              if (!recoveryTimes.has(index)) recoveryTimes.set(index, elapsed)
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
      if (reply.retry === 'route' && unavailable) continue
      if (reply.retry === 'WRITE_CONCERN_ERROR') timedOutWrites.add(position)
      await delay(randomInt(1, pause + 1))
      pause = Math.min(2000, pause * 2)
    }
  }
  function report(action, count) {
    latency.sort((a, b) => a - b)
    const times = [...recoveryTimes.values()].sort((a, b) => a - b)
    console.log(
      JSON.stringify({
        action,
        count: count + probes,
        probes,
        elapsedMs: Math.round(performance.now() - start),
        completed: latency.length,
        confirmed,
        duringOutage,
        planned,
        leases,
        controller,
        drainMs,
        affected: affected.size,
        promoted: promoted.size,
        firstAffectedWriteMs,
        firstReplacementReplyMs,
        firstPromotionWriteMs,
        p99PromotionWriteMs: times[Math.ceil(affected.size * 0.99) - 1],
        lastPromotionWriteMs: times.at(-1),
        withinFiveSeconds: times.filter(ms => ms <= 5000).length,
        timedOutWrites: timedOutWrites.size,
        retries,
        outstanding,
        peak,
        p99Ms: Math.ceil(latency[Math.floor(latency.length * 0.99)]),
      }),
    )
  }
  let restarting
  let issued = 0
  let restartAt = Number.POSITIVE_INFINITY
  function restartAfterOutage() {
    restartAt = issued + outagePositions
    if (restartAt >= requests) throw new Error('The selected voter stopped too late to leave traffic after its restart')
  }
  function schedule(position) {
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
  async function stop() {
    const east = children[0]
    const status = await east.request({ action: 'status' })
    controller = status.controller
    if (failover) {
      if (controller !== (process.argv.includes('--lose-controller') ? 'active' : 'standby'))
        throw new Error('The selected voter changed controller roles before the crash')
      if (routes.size !== active || status.primaries.length !== active / voters.length)
        throw new Error('The selected voter must serve a third of the active databases')
      for (const id of status.primaries) affected.add(id)
      outageStarted = performance.now()
    }
    if (planned) {
      await east.request({ action: 'drain' })
      drainMs = Math.ceil(performance.now() - outageStarted)
    }
    stopped = east
    const exited = once(east, 'exit')
    if (!east.kill('SIGKILL')) throw new Error('The selected voter did not receive the kill signal')
    await exited
    if (failover) {
      for (const index of affected) {
        probes++
        schedule(requests + index * 3)
      }
    }
  }
  for (let position = 0; position < requests; position++) {
    await delay(Math.max(0, start + position * REQUEST_INTERVAL_MS - performance.now()))
    if (failure) throw failure
    issued = position
    if (position === healthy) {
      report('healthy', position)
      if (failover) {
        await stop()
        restartAfterOutage()
      } else {
        for (const [index, target] of routes) if (target === 0) affected.add(index)
        outageStarted = performance.now()
        void stop()
          .then(restartAfterOutage)
          .catch(error => {
            failure = error
          })
      }
    }
    if (position === restartAt) {
      report('outage', position)
      restarting = restart().catch(error => {
        failure = error
      })
    }
    schedule(position)
  }
  await restarting
  while (outstanding && !failure) await delay(50)
  if (failure) throw failure
  report('mixed', requests)
  if (!duringOutage || !promoted.size || promoted.size !== affected.size || latency.length !== requests + probes)
    throw new Error('The remaining voters did not take over')
  if (failover) {
    console.log(JSON.stringify({ action: 'recovery', milliseconds: Object.fromEntries(recoveryTimes) }))
    if ([...recoveryTimes.values()].filter(ms => ms <= 5000).length < Math.ceil(affected.size * 0.99)) {
      console.error('Fewer than 99% of affected databases confirmed a majority write within five seconds')
      process.exitCode = 1
    }
    return [...affected]
  }
}
