import { fork } from 'node:child_process'
import { randomBytes, randomUUID } from 'node:crypto'
import { mkdir, mkdtemp, rm } from 'node:fs/promises'
import { createRequire } from 'node:module'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { setTimeout as delay } from 'node:timers/promises'
import { fileURLToPath } from 'node:url'
import { restoreBackup } from '../packages/ts/dist/backup/index.mjs'
import { Sirannon } from '../packages/ts/dist/core/index.mjs'
import { betterSqlite3 } from '../packages/ts/dist/driver/better-sqlite3.mjs'
import { createEtcdCoordinator } from '../packages/ts/dist/replication/coordinator/etcd.mjs'
import { coordinatorBackupGroup, ReplicationNode } from '../packages/ts/dist/replication/index.mjs'
import { directoryDestination } from '../packages/ts/src/__tests__/failover/directory-destination.ts'

const endpoint = process.env.SIRANNON_ETCD_ENDPOINT
if (!endpoint || !/^http:\/\/127\.0\.0\.1:\d+$/.test(endpoint))
  throw new Error('Set SIRANNON_ETCD_ENDPOINT to a disposable local etcd instance')
const voters = ['east', 'north', 'west']
const concurrency = 24
const databases = process.argv.includes('--smoke') ? concurrency : 60_000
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
      request.action === 'close' ? 900_000 : 120_000,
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
  async function send(action, start) {
    const request = { action, start }
    const replies = await Promise.allSettled(children.map(child => command(child, request)))
    return replies.map(reply => {
      if (reply.status === 'rejected') throw reply.reason
      return reply.value
    })
  }
  async function phase(action, round = 0) {
    const since = performance.now()
    for (let start = 0; start < databases; start += concurrency) {
      if (action === 'create') await send('open', start)
      const readings = await send(action, start)
      const completed = Math.min(databases, start + concurrency)
      if (completed % 240 === 0 || completed === databases)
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
    await phase('create')
    for (let i = 1; i <= rounds; i++) await phase('write', i)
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
  const registry = new Sirannon({ driver, writerPoolSize: 2 })
  const coordinator = createEtcdCoordinator({ hosts: [endpoint], keyPrefix, allowInsecure: true })
  const clusterId = 'storage'
  const node = new ReplicationNode({
    nodeId,
    clusterId,
    coordinator,
    transport: { host: '127.0.0.1', insecure: true },
    onError,
  })
  let failure
  let backups = 0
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
      const rows = reader.prepare('SELECT id, quantity FROM orders').all()
      if (rows.length !== 1 || rows[0].id !== 1 || rows[0].quantity !== rounds)
        throw new Error(`Incorrect orders on ${nodeId} in ${path}`)
    } finally {
      reader.close()
    }
  }
  async function apply(action, index) {
    const id = `orders-${index}`
    const path = join(root, nodeId, `${id}.sqlite`)
    const hash = Array.from(id).reduce((n, c) => (Math.imul(n, 31) + c.charCodeAt(0)) >>> 0, 0)
    const primary = voters[hash % voters.length] === nodeId
    if (action === 'open') {
      const db = await registry.open(id, path, {
        replicated: true,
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
      })
      await node.attach(db, { groupId: id, role: primary ? 'primary' : 'replica', votingDataBearingNodeIds: voters })
      return
    }
    const engine = node.database(id)
    const deadline = performance.now() + 60_000
    while (
      engine.status().coordinator?.inSyncNodeIds.length !== voters.length ||
      (primary && !engine.status().health.canWrite)
    ) {
      if (performance.now() > deadline) throw new Error(`${nodeId} failed to join ${id}`)
      await delay(50)
    }
    if (action === 'verify') {
      verify(path)
      if (primary) {
        await registry.get(id).captureBackupChanges()
        const destination = directoryDestination(join(root, 'backups', id))
        const destPath = path + '.restored'
        await restoreBackup({ driver, encryption, destination, destPath })
        verify(destPath)
        await rm(destPath)
      }
    } else if (primary) {
      if (action === 'create')
        await engine.execute('CREATE TABLE orders(id INTEGER PRIMARY KEY, quantity INTEGER NOT NULL)', undefined, write)
      else
        await engine.execute(
          'INSERT INTO orders VALUES(1,1) ON CONFLICT(id) DO UPDATE SET quantity=quantity+1',
          undefined,
          write,
        )
    }
  }
  process.on('disconnect', () => process.exit(1))
  process.on('message', async ({ action, start }) => {
    try {
      if (action === 'close') {
        await node.stop()
        await registry.shutdown()
        await coordinator.close()
      } else {
        await Promise.all(
          Array.from({ length: Math.min(concurrency, databases - start) }, (_, i) => apply(action, start + i)),
        )
      }
      if (failure) throw failure
      process.send({
        nodeId,
        peakBytes: process.resourceUsage().maxRSS * 1024,
        heapBytes: process.memoryUsage().heapUsed,
        backups,
      })
    } catch (error) {
      process.send({ error: error.stack ?? String(error) })
    }
  })
}

if (process.send) await voter()
else await measure()
