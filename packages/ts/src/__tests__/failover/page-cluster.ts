import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { setTimeout as delay } from 'node:timers/promises'
import type { Interceptor } from '@grpc/grpc-js'
import { Sirannon } from '../../core/sirannon.js'
import type { DatabaseOptions } from '../../core/types.js'
import { betterSqlite3 } from '../../drivers/better-sqlite3/index.js'
import { createEtcdCoordinator } from '../../replication/coordinator/etcd.js'
import type { ReplicationEngine } from '../../replication/engine.js'
import { type ReplicationGroupConfig, ReplicationNode } from '../../replication/node.js'
import { builtSirannonSqliteBindingPath } from '../helpers/sirannon-sqlite.js'
import { cleanupRunResources, failoverRunPrefix, startEtcdCluster } from './docker.js'

export const ids = ['warehouse', 'store', 'depot']
export const clusterId = 'stock'

export function preferredVoter(groupId: string, voters = ids): string {
  let hash = 0
  for (const character of groupId) hash = (Math.imul(hash, 31) + character.charCodeAt(0)) >>> 0
  const voter = voters[hash % voters.length]
  if (voter === undefined) throw new Error('The cluster has no voters')
  return voter
}

/**
 * Opens copies of a hosted database in the test process.
 * @param hosts - The coordinator endpoints.
 * @param keyPrefix - The key prefix for this group.
 * @param groupId - The database that the nodes share.
 * @param directory - The directory that holds one file for each node.
 * @param key - The shared key. Omit it for plaintext.
 * @param lastKey - The key for the third voter in the failed upgrade test.
 * @param voters - The IDs of the group's voters.
 * @returns The nodes and the connections that the test controls.
 * @internal
 */
export function pageCluster(
  hosts: string[],
  keyPrefix: string,
  groupId: string,
  directory: string,
  key?: Uint8Array,
  lastKey = key,
  voters = ids,
) {
  const binding = builtSirannonSqliteBindingPath()
  if (!binding) throw new Error('Page replication needs Sirannon SQLite')
  const patched = betterSqlite3({ encryption: !!key, rowCounts: !key, sqliteBindingPath: binding })
  const drivers = voters.map(() => patched)
  const nodesWithoutDriverSetting = new Set<number>()
  const registries: Sirannon[] = []
  const coordinators: ReturnType<typeof createEtcdCoordinator>[] = []
  const nodes: ReplicationNode[] = []
  const engines: ReplicationEngine[] = []
  const errors = new Set<string>()
  const routes = new Map<number, { port: number; replicationEndpoint: string }>()
  function route(i: number, port: number, replicationEndpoint: string) {
    routes.set(i, { port, replicationEndpoint })
  }
  const interceptors = new Map<number, Interceptor>()
  function interceptCoordinator(i: number, interceptor: Interceptor) {
    interceptors.set(i, interceptor)
  }
  async function stop(i: number) {
    await nodes[i]?.stop()
    await registries[i]?.shutdown()
    await coordinators[i]?.close()
  }
  async function until(check: () => boolean | Promise<boolean>) {
    const end = Date.now() + 15000
    while (Date.now() < end) {
      if (await check()) return
      await delay(50)
    }
    const group = await Promise.any(coordinators.flatMap(c => c.getReplicationGroupState(clusterId, groupId)))
    throw new Error(
      JSON.stringify({ errors: [...errors], group, health: engines.map(e => e.status().health) }, (_, value) =>
        typeof value === 'bigint' ? String(value) : value,
      ),
    )
  }
  async function startNode(i: number) {
    const nodeId = voters[i]
    const interceptor = interceptors.get(i)
    const coordinator = createEtcdCoordinator({
      hosts,
      keyPrefix,
      allowInsecure: true,
      grpcOptions: interceptor && { interceptors: [interceptor] },
    })
    coordinators[i] = coordinator
    const driver = drivers[i]
    const registry = new Sirannon({ driver, writerPoolSize: 1 })
    registries[i] = registry
    const route = routes.get(i)
    const node = new ReplicationNode({
      nodeId,
      clusterId,
      coordinator,
      driver: nodesWithoutDriverSetting.has(i) ? undefined : driver,
      replicationEndpoint: route?.replicationEndpoint,
      transport: { host: '127.0.0.1', port: route?.port, insecure: true },
      controller: { tickIntervalMs: 100 },
      sessionTtlMs: 3500,
    })
    nodes[i] = node
    await node.start()
    return { node, registry, nodeId }
  }
  async function openNode(
    i: number,
    featureLevel?: 5 | 6 | 7,
    limits: Pick<
      ReplicationGroupConfig,
      'maxPendingBatches' | 'maxCopyBytesPerSecond' | 'maxCompactionBytesPerSecond'
    > = {},
    options?: DatabaseOptions,
  ) {
    const { node, registry, nodeId } = await startNode(i)
    const fileKey = i === 2 ? lastKey : key
    const db = await registry.open(groupId, join(directory, `${nodeId}.db`), {
      ...options,
      replicated: true,
      encryption: fileKey && { key: () => Uint8Array.from(fileKey) },
    })
    const engine = await node.attach(db, {
      groupId,
      role: i ? 'replica' : 'primary',
      votingDataBearingNodeIds: voters,
      featureLevel,
      ...limits,
      maxChangeBytes: 4096,
      maxReplicaLagMs: 3000,
    })
    engine.on('replication-error', event => errors.add(`${nodeId} ${event.operation} ${event.error.message}`))
    engines[i] = engine
  }

  return {
    registries,
    coordinators,
    nodes,
    engines,
    errors,
    drivers,
    nodesWithoutDriverSetting,
    startNode,
    openNode,
    stop,
    until,
    route,
    interceptCoordinator,
  }
}

/**
 * Runs a page cluster test against a fresh etcd cluster and a fresh directory, and removes both afterwards.
 * @param test - The test, which receives the directory and the coordinator endpoints.
 * @internal
 */
export async function onEtcd(test: (directory: string, hosts: string[]) => Promise<void>) {
  const directory = await mkdtemp(join(tmpdir(), 'page-replication-'))
  const prefix = failoverRunPrefix()
  const external = process.env.SIRANNON_ETCD_ENDPOINT
  try {
    const hosts = external ? [external] : (await startEtcdCluster(prefix)).endpoints
    await test(directory, hosts)
  } finally {
    if (!external) await cleanupRunResources(prefix)
    await rm(directory, { force: true, recursive: true })
  }
}
