import { fork } from 'node:child_process'
import { randomBytes, randomInt, randomUUID } from 'node:crypto'
import { mkdir, mkdtemp, rm } from 'node:fs/promises'
import { createRequire } from 'node:module'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { setTimeout as delay, setImmediate as yieldToIO } from 'node:timers/promises'
import { fileURLToPath } from 'node:url'
import { restoreBackup } from '../packages/ts/dist/backup/index.mjs'
import { Sirannon } from '../packages/ts/dist/core/index.mjs'
import { betterSqlite3 } from '../packages/ts/dist/driver/better-sqlite3.mjs'
import { createEtcdCoordinator } from '../packages/ts/dist/replication/coordinator/etcd.mjs'
import {
  coordinatorBackupGroup,
  executeOnce,
  ReplicationNode,
  ReplicationPool,
  WRITE_RECEIPTS_SCHEMA,
} from '../packages/ts/dist/replication/index.mjs'
import { directoryDestination } from '../packages/ts/src/__tests__/failover/directory-destination.ts'

const endpoint = process.env.SIRANNON_ETCD_ENDPOINT
if (!endpoint || !/^http:\/\/127\.0\.0\.1:\d+$/.test(endpoint))
  throw new Error('Set SIRANNON_ETCD_ENDPOINT to a disposable local etcd instance')
const voters = ['east', 'north', 'west']
const concurrency = 8
const batch = process.argv.includes('--smoke') ? 24 : 240
const databases = process.argv.includes('--smoke') ? batch : process.argv.includes('--pilot') ? 960 : 60_000
const smallPages = process.argv.includes('--small-pages')
const maxOpen = 384
const reserve = concurrency * voters.length
const write = { writeConcern: { level: 'all', timeoutMs: 5000 } }
const rounds = 2
const capacity = 2 * 1024 ** 3

function command(child, request) {
  return new Promise((resolve, reject) => {
    function finish(reply) {
      child.off('message', finish)
      child.off('exit', exited)
      child.off('error', failed)
      clearTimeout(timer)
      if (reply.error) reject(new Error(reply.error))
      else resolve(reply)
    }
    function exited(code, signal) {
      finish({ error: `Voter exited with ${signal ?? code}` })
    }
    function failed(error) {
      finish({ error: error.message })
    }
    const timer = setTimeout(
      () => finish({ error: `Voter timed out during ${request.action}` }),
      request.action === 'close' ? 900_000 : 360_000,
    )
    if (!child.connected) return exited(child.exitCode, child.signalCode)
    child.once('message', finish)
    child.once('exit', exited)
    child.once('error', failed)
    child.send(request, error => {
      if (error) failed(error)
    })
  })
}

async function measure() {
  const root = await mkdtemp(join(tmpdir(), 'sirannon-hosted-'))
  const prefix = `hosted-${randomUUID()}`
  const children = []
  async function send(action, start, round) {
    const request = { action, start, round }
    const replies = await Promise.allSettled(children.map(child => command(child, request)))
    return replies.map(reply => {
      if (reply.status === 'rejected') throw reply.reason
      return reply.value
    })
  }
  async function phase(action, round = 0) {
    const since = performance.now()
    for (let start = 0; start < databases; start += batch) {
      if (smallPages && action === 'create') await send('provision', start)
      const readings = await send(action, start, round)
      const completed = Math.min(databases, start + batch)
      console.log(
        JSON.stringify({ action, round, completed, elapsedMs: Math.round(performance.now() - since), readings }),
      )
      if (readings.some(reading => reading.peakBytes > capacity))
        throw new Error(`A voter exceeded 2 GiB at ${completed} databases`)
    }
  }
  try {
    for (const id of voters) {
      await mkdir(join(root, id))
      children.push(fork(new URL(import.meta.url), [id, root, prefix, ...process.argv.slice(2)]))
    }
    await send('start')
    await phase('create')
    if (databases === batch) await send('idle')
    for (let i = 1; i <= rounds; i++) {
      await phase('write', i)
      if (databases === batch) await send('idle')
    }
    if (databases > batch) await send('idle')
    await phase('verify')
    const readings = await send('close')
    console.log(JSON.stringify({ action: 'close', readings }))
    if (readings.some(reading => reading.peakBytes > capacity)) throw new Error('A voter exceeded 2 GiB at shutdown')
  } finally {
    await Promise.all(
      children.map(
        child =>
          new Promise(resolve => {
            if (child.exitCode !== null || child.signalCode !== null) {
              resolve()
              return
            }
            child.once('exit', resolve)
            child.kill()
          }),
      ),
    )
    await rm(root, { recursive: true, force: true })
  }
}

async function voter() {
  const [nodeId, root, keyPrefix] = process.argv.slice(2)
  const key = randomBytes(32)
  const binding = fileURLToPath(
    new URL(`../native/sqlite/out/${process.platform}-${process.arch}/better_sqlite3.node`, import.meta.url),
  )
  const sqlite = createRequire(new URL('../packages/ts/package.json', import.meta.url))('@delali/sirannon-sqlite')
  const driver = betterSqlite3({ encryption: true, sqliteBindingPath: binding })
  const registry = new Sirannon({ driver, writerPoolSize: 4 })
  const coordinator = createEtcdCoordinator({ hosts: [endpoint], keyPrefix, allowInsecure: true })
  const clusterId = 'storage'
  const node = new ReplicationNode({
    nodeId,
    clusterId,
    coordinator,
    transport: { host: '127.0.0.1', insecure: true },
    maxConcurrentSyncs: concurrency * voters.length,
    maxConcurrentBackups: 8,
    onError,
  })
  let failure
  let backups = 0
  let retries = 0
  let waits = 0
  let longestMs = 0
  await node.start()
  function onError(error) {
    failure ??= error
  }
  function onRun() {
    backups++
  }
  const encryption = { key: () => key }
  function verify(path) {
    const reader = new sqlite(path, { readonly: true, nativeBinding: binding })
    try {
      reader.pragma(`key = "x'${key.toString('hex')}'"`)
      if (smallPages && reader.pragma('page_size', { simple: true }) !== 1024)
        throw new Error(`Unexpected SQLite page size in ${path}`)
      const rows = reader.prepare('SELECT id, quantity FROM orders').all()
      const receipts = reader.prepare('SELECT count(*) AS total FROM write_receipts').get()
      if (rows.length !== 1 || rows[0].id !== 1 || rows[0].quantity !== rounds || receipts.total !== rounds)
        throw new Error(`Incorrect orders on ${nodeId} in ${path}`)
    } finally {
      reader.close()
    }
  }
  function isPrimary(id) {
    const hash = Array.from(id).reduce((n, c) => (Math.imul(n, 31) + c.charCodeAt(0)) >>> 0, 0)
    return voters[hash % voters.length] === nodeId
  }
  const catalogue = new Set(Array.from({ length: databases }, (_, index) => `orders-${index}`))
  const pool = new ReplicationPool({ node, registry, maxOpen, idleTimeoutMs: 5000, resolve })
  function resolve(id) {
    if (!catalogue.has(id)) return
    return {
      path: join(root, nodeId, `${id}.sqlite`),
      replication: {
        role: isPrimary(id) ? 'primary' : 'replica',
        votingDataBearingNodeIds: voters,
        ackTimeoutMs: 1000,
      },
      options: {
        connectionIdleTimeout: 5000,
        connectionSettings: { cacheSizeKiB: 64 },
        synchronous: 'full',
        encryption,
        backups: {
          destination: directoryDestination(join(root, 'backups', id)),
          replicationGroup: coordinatorBackupGroup({ coordinator, clusterId, groupId: id, nodeId }),
          preferredNode: 'primary',
          onRun,
          onError,
        },
      },
    }
  }
  async function confirm(engine, id, action, round) {
    const started = performance.now()
    const sql = 'CREATE TABLE IF NOT EXISTS orders(id INTEGER PRIMARY KEY, quantity INTEGER NOT NULL)'
    const request = {
      scope: id,
      requestId: String(round),
      sql: 'INSERT INTO orders VALUES(1,1) ON CONFLICT(id) DO UPDATE SET quantity=quantity+1',
    }
    for (let attempt = 0; ; attempt++) {
      try {
        if (action === 'create') {
          if (attempt === 0) await engine.executeTransaction([{ sql }, { sql: WRITE_RECEIPTS_SCHEMA }], write)
          else {
            await engine.query('SELECT count(*) FROM write_receipts')
            await engine.execute(sql, undefined, write)
          }
        } else await executeOnce(engine, request, write)
        longestMs = Math.max(longestMs, Math.ceil(performance.now() - started))
        return
      } catch (error) {
        if (error.code !== 'WRITE_CONCERN_ERROR' || attempt >= 6) throw error
        retries++
        const seq = engine.getCurrentSeq()
        console.error(JSON.stringify({ at: Date.now(), nodeId, id, action, round, attempt, error: error.message }))
        const deadline = started + 120_000
        do {
          if (failure) throw failure
          if (performance.now() >= deadline) throw error
          await delay(randomInt(100, 300))
        } while (
          engine.status().peers.filter(peer => peer.connected && peer.lastAckedSeq >= seq).length !==
          voters.length - 1
        )
        if (attempt) await delay(randomInt(100, 250 * 2 ** attempt))
      }
    }
  }
  async function withCapacity(id, work) {
    const deadline = performance.now() + 120_000
    let pause = 25
    for (;;) {
      if (failure) throw failure
      if (pool.size < maxOpen - reserve) {
        let started = false
        try {
          return await pool.withDatabase(id, engine => {
            started = true
            return work(engine)
          })
        } catch (error) {
          if (started || error.code !== 'WRITE_OVERLOADED') throw error
        }
      }
      if (performance.now() > deadline) throw new Error(`${nodeId} has no capacity for ${id}`)
      if (pause === 25) waits++
      await delay(randomInt(1, pause + 1))
      pause = Math.min(500, pause * 2)
    }
  }
  async function apply(action, index, round) {
    const id = `orders-${index}`
    const path = join(root, nodeId, `${id}.sqlite`)
    const primary = isPrimary(id)
    if (action === 'provision') {
      const file = await driver.open(path, { encryption: { key }, synchronous: 'full', walMode: false })
      try {
        await file.exec('PRAGMA page_size = 1024; PRAGMA journal_mode = WAL')
      } finally {
        await file.close()
      }
      await yieldToIO()
    } else if (action === 'verify') {
      verify(path)
      if (primary) {
        const destination = directoryDestination(join(root, 'backups', id))
        const destPath = `${path}.restored`
        await restoreBackup({ driver, encryption, destination, destPath })
        verify(destPath)
        await rm(destPath)
      }
    } else if (primary)
      await withCapacity(id, async engine => {
        const deadline = performance.now() + 120_000
        while (
          engine.status().coordinator?.inSyncNodeIds.length !== voters.length ||
          !engine.status().health.canWrite
        ) {
          if (failure) throw failure
          if (performance.now() > deadline)
            throw new Error(
              `${nodeId} failed to join ${id}: ${JSON.stringify(engine.status(), (_, value) => (typeof value === 'bigint' ? String(value) : value))}`,
            )
          await delay(20)
        }
        await confirm(engine, id, action, round)
      }).catch(error => {
        const state = node.database(id)?.status()
        console.error(
          JSON.stringify({ nodeId, id, action, state }, (_, value) =>
            typeof value === 'bigint' ? String(value) : value,
          ),
        )
        throw error
      })
  }
  process.on('disconnect', () => process.exit(1))
  process.on('message', async ({ action, start, round }) => {
    try {
      if (action === 'start') await pool.start()
      else if (action === 'idle') {
        const deadline = performance.now() + 60_000
        while (pool.size) {
          if (failure) throw failure
          if (performance.now() > deadline) throw new Error(`${nodeId} has ${pool.size} groups left open`)
          await delay(50)
        }
      } else if (action === 'close') {
        await pool.stop()
        await node.stop()
        await registry.shutdown()
        await coordinator.close()
      } else {
        let next = start
        const end = Math.min(databases, start + batch)
        async function consume() {
          while (next < end) await apply(action, next++, round)
        }
        await Promise.all(Array.from({ length: concurrency }, consume))
      }
      if (failure) throw failure
      process.send({
        nodeId,
        peakBytes: process.resourceUsage().maxRSS * 1024,
        heapBytes: process.memoryUsage().heapUsed,
        backups,
        retries,
        waits,
        longestMs,
        open: pool.size,
      })
    } catch (error) {
      process.send({ error: error.stack ?? String(error) })
    }
  })
}

if (process.send) await voter()
else await measure()
