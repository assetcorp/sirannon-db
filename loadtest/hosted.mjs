import { createHash, createHmac, randomBytes, randomInt, randomUUID } from 'node:crypto'
import { rmSync } from 'node:fs'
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

import { failover, leases, startVoters, status } from './hosted-failover.mjs'
import { assertEmptyFolder, folderOption, restoreRun, saveRun, stopVoters } from './hosted-saved.mjs'
import { drain, launch, mixed, recovery, seed, serve, verifyTraffic, voters } from './hosted-traffic.mjs'

const endpoint = process.env.SIRANNON_ETCD_ENDPOINT
if (!endpoint || !/^http:\/\/127\.0\.0\.1:\d+$/.test(endpoint))
  throw new Error('Set SIRANNON_ETCD_ENDPOINT to a disposable local etcd instance')
const concurrency = 8
const batch = process.argv.includes('--smoke') ? 24 : 240
const databases = process.argv.includes('--smoke') ? batch : process.argv.includes('--pilot') ? 960 : 60_000
const smallPages = process.argv.includes('--small-pages')
const maxOpen = 384
const reserve = concurrency * voters.length
const write = { writeConcern: { level: 'all', timeoutMs: 5000 } }
const rounds = 2
const capacity = 2 * 1024 ** 3

async function measure() {
  const from = folderOption('--from')
  const save = folderOption('--save')
  if (from && save) throw new Error('Choose either --from or --save')
  if (save) await assertEmptyFolder(save)
  const root = await mkdtemp(join(tmpdir(), 'sirannon-hosted-'))
  const saved = from
    ? await restoreRun(from, root, endpoint, { databases, smallPages }).catch(error => {
        rmSync(root, { recursive: true, force: true })
        throw error
      })
    : undefined
  const prefix = saved?.prefix ?? `hosted-${randomUUID()}`
  const children = []
  let probes
  const master = saved?.master ?? randomBytes(32).toString('hex')
  function voterProcess(id) {
    return launch([id, root, prefix, ...process.argv.slice(2)])
  }
  async function restart() {
    const child = voterProcess(voters[0])
    children[0] = child
    const reading = await child.request({ action: 'start', master, returning: true })
    console.log(JSON.stringify({ action: 'returned', reading }))
  }
  async function send(action, start, round) {
    const request = { action, start, round, probes: action === 'verify' ? probes : undefined }
    const replies = await Promise.allSettled(children.map(child => child.request(request)))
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
      if (!from) await mkdir(join(root, id))
      children.push(voterProcess(id))
    }
    console.log(JSON.stringify({ action: 'start', readings: await startVoters(children, master) }))
    if (!from) await phase('create')
    if (databases === batch) await send('idle')
    if (save) {
      await send('close')
      await stopVoters(children)
      await saveRun(save, root, endpoint, { prefix, master, databases, smallPages })
      children.splice(0, children.length, ...voters.map(id => voterProcess(id)))
      console.log(JSON.stringify({ action: 'start', readings: await startVoters(children, master) }))
    }
    for (let i = 1; i <= rounds; i++) {
      await phase('write', i)
      if (databases === batch || (recovery && i === 1)) await send('idle')
      if (recovery && i === 1) probes = await mixed(children, restart)
    }
    if (databases > batch) await send('idle')
    console.log(JSON.stringify({ action: 'idle', databases }))
    await phase('verify')
    const readings = await send('close')
    console.log(JSON.stringify({ action: 'close', readings }))
    if (readings.some(reading => reading.peakBytes > capacity)) throw new Error('A voter exceeded 2 GiB at shutdown')
  } catch (error) {
    console.error(error)
    throw error
  } finally {
    await stopVoters(children)
    rmSync(root, { recursive: true, force: true })
  }
}

async function voter() {
  const [nodeId, root, keyPrefix] = process.argv.slice(2)
  let master
  function keyFor(id) {
    return createHmac('sha256', master).update(id).digest()
  }
  const binding = fileURLToPath(
    new URL(`../native/sqlite/out/${process.platform}-${process.arch}/better_sqlite3.node`, import.meta.url),
  )
  const sqlite = createRequire(new URL('../packages/ts/package.json', import.meta.url))('@delali/sirannon-sqlite')
  const driver = betterSqlite3({ encryption: true, sqliteBindingPath: binding })
  const registry = new Sirannon({ driver, writerPoolSize: failover ? concurrency : recovery ? 2 : 4 })
  const coordinator = createEtcdCoordinator({ hosts: [endpoint], keyPrefix, allowInsecure: true })
  const clusterId = 'storage'
  const node = new ReplicationNode({
    nodeId,
    clusterId,
    coordinator,
    transport: { host: '127.0.0.1', insecure: true },
    maxConcurrentSyncs: recovery && !failover ? 8 : reserve,
    ...leases,
    maxConcurrentBackups: 8,
    onError,
  })
  let failure
  let backups = 0
  let retries = 0
  let waits = 0
  let longestMs = 0

  function onError(error) {
    failure ??= error
  }
  function onRun() {
    backups++
  }
  function verify(path, index, id, probes) {
    const key = keyFor(id)
    const reader = new sqlite(path, { readonly: true, nativeBinding: binding })
    try {
      reader.pragma(`key = "x'${key.toString('hex')}'"`)
      if (smallPages && reader.pragma('page_size', { simple: true }) !== 1024)
        throw new Error(`Unexpected SQLite page size in ${path}`)
      const rows = reader.prepare('SELECT id, quantity FROM orders').all()
      const keys = [
        ...Array.from({ length: rounds }, (_, round) => String(round + 1)),
        ...verifyTraffic(reader, index, path, probes),
      ]
      const receipts = new Set(reader.prepare('SELECT request_key FROM write_receipts').pluck().all())
      for (const requestId of keys) {
        const digest = createHash('sha256')
          .update(JSON.stringify([id, requestId]))
          .digest('hex')
        if (!receipts.delete(digest)) throw new Error(`Missing receipt in ${path} for request ${requestId}`)
      }
      if (rows.length !== 1 || rows[0].id !== index + 1 || rows[0].quantity !== rounds || receipts.size)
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
  let pool
  async function resolve(id) {
    if (!catalogue.has(id)) return
    return {
      path: join(root, nodeId, `${id}.sqlite`),
      replication: {
        role: isPrimary(id) ? 'primary' : 'replica',
        votingDataBearingNodeIds: voters,
        ...(failover ? { maxReplicaLagMs: write.writeConcern.timeoutMs } : {}),
        ...(recovery ? {} : { ackTimeoutMs: 1000 }),
      },
      options: {
        connectionIdleTimeout: 5000,
        connectionSettings: { cacheSizeKiB: 64, secureDelete: true },
        synchronous: 'full',
        encryption: { key: () => keyFor(id) },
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
      sql: 'INSERT INTO orders VALUES(?,1) ON CONFLICT(id) DO UPDATE SET quantity=quantity+1',
      params: [Number(id.slice(7)) + 1],
    }
    for (let attempt = 0; ; attempt++) {
      try {
        if (action === 'create') {
          if (attempt === 0)
            await engine.executeTransaction(
              [{ sql }, { sql: WRITE_RECEIPTS_SCHEMA }, ...seed(Number(id.slice(7)))],
              write,
            )
          else
            await engine.transaction(async tx => {
              await tx.query('SELECT count(*) FROM orders')
              await tx.query('SELECT count(*) FROM write_receipts')
            }, write)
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
  async function apply(action, index, round, probes) {
    const id = `orders-${index}`
    const path = join(root, nodeId, `${id}.sqlite`)
    const primary = isPrimary(id)
    const encryption = { key: () => keyFor(id) }
    if (action === 'provision') {
      const file = await driver.open(path, { encryption: { key: keyFor(id) }, synchronous: 'full', walMode: false })
      try {
        await file.exec('PRAGMA page_size = 1024; PRAGMA journal_mode = WAL')
      } finally {
        await file.close()
      }
      await yieldToIO()
    } else if (action === 'verify') {
      verify(path, index, id, probes)
      if (primary) {
        const destination = directoryDestination(join(root, 'backups', id))
        const destPath = `${path}.restored`
        await restoreBackup({ driver, encryption, destination, destPath })
        verify(destPath, index, id, probes)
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
  process.on('message', async message => {
    const { action, start, round, serial, position, master: secret, returning, unavailable, probes } = message
    try {
      if (action === 'start') {
        master = Buffer.from(secret, 'hex')
        pool = new ReplicationPool({
          node,
          registry,
          maxOpen,
          idleTimeoutMs: 5000,
          resolve,
          maxRecovering: returning ? 24 : 0,
        })
        await pool.start()
        if (returning && process.argv.includes('--drain')) await node.setDraining(false)
      } else if (action === 'drain') {
        await drain(node, pool, nodeId, catalogue)
      } else if (action === 'status') {
        process.send({ serial, ...status(node, pool, nodeId, message.starting) })
        return
      } else if (action === 'request') {
        if (failure) throw failure
        const reply = await serve(pool, nodeId, position, unavailable)
        process.send({ serial, ...reply })
        return
      } else if (action === 'idle') {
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
          while (next < end) {
            const index = next++
            try {
              await apply(action, index, round, probes)
            } catch (error) {
              console.error(JSON.stringify({ action, nodeId, index, error: error.message }))
              throw error
            }
          }
        }
        await Promise.all(Array.from({ length: concurrency }, consume))
      }
      if (failure) throw failure
      process.send({
        serial,
        pid: process.pid,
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
      process.send({ serial, error: error.stack ?? String(error) })
    }
  })
}

if (process.send) await voter()
else await measure()
