import { randomUUID } from 'node:crypto'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import {
  allocatePort,
  cleanupRunResources,
  docker,
  ETCD_IMAGE,
  type EtcdClusterHandle,
  failoverRunPrefix,
  waitForHttpOk,
} from './docker.js'

const BACKUP_FILE = '/backup.db'
const DATA_DIRECTORY = '/etcd-data'

export interface EtcdRestoreRun {
  directory: string
  prefix: string
  keyPrefix: string
  etcd: EtcdClusterHandle
}

function etcdCommand(port: number): string[] {
  return [
    '-p',
    `127.0.0.1:${port}:2379`,
    ETCD_IMAGE,
    '/usr/local/bin/etcd',
    '--data-dir',
    DATA_DIRECTORY,
    '--listen-client-urls',
    'http://0.0.0.0:2379',
    '--advertise-client-urls',
    `http://127.0.0.1:${port}`,
  ]
}

async function startEtcdWithDefaultIdentity(prefix: string): Promise<EtcdClusterHandle> {
  const port = await allocatePort()
  const name = `${prefix}-etcd`
  await docker(['run', '--detach', '--name', name, ...etcdCommand(port)])
  const endpoint = `http://127.0.0.1:${port}`
  await waitForHttpOk(`${endpoint}/health`, 30_000)
  return { networkName: '', containerNames: [name], clientPorts: [port], endpoints: [endpoint] }
}

export async function withRestorableEtcd(test: (run: EtcdRestoreRun) => Promise<void>): Promise<void> {
  const directory = await mkdtemp(join(tmpdir(), 'etcd-restore-'))
  const prefix = failoverRunPrefix()
  try {
    const etcd = await startEtcdWithDefaultIdentity(prefix)
    await test({ directory, prefix, keyPrefix: randomUUID(), etcd })
  } finally {
    await cleanupRunResources(prefix)
    await rm(directory, { force: true, recursive: true })
  }
}

export async function saveEtcdBackup({ etcd, directory }: EtcdRestoreRun): Promise<string> {
  const [member] = etcd.containerNames
  if (member === undefined) throw new Error('The etcd cluster has no member')
  const backup = join(directory, 'etcd-backup.db')
  await docker(['exec', member, '/usr/local/bin/etcdctl', 'snapshot', 'save', BACKUP_FILE])
  await docker(['cp', `${member}:${BACKUP_FILE}`, backup])
  return backup
}

async function prepareRestoredEtcd(prefix: string, backup: string, port: number): Promise<() => Promise<string>> {
  const restore = `${prefix}-etcd-restore`
  const restored = `${prefix}-etcd-restored`
  const data = `${backup}.restored`
  await docker([
    'create',
    '--name',
    restore,
    ETCD_IMAGE,
    '/usr/local/bin/etcdutl',
    'snapshot',
    'restore',
    BACKUP_FILE,
    '--initial-cluster-token',
    restored,
    '--bump-revision',
    '1000000000',
    '--mark-compacted',
    '--data-dir',
    DATA_DIRECTORY,
  ])
  await docker(['cp', backup, `${restore}:${BACKUP_FILE}`])
  await docker(['start', '--attach', restore])
  await docker(['cp', `${restore}:${DATA_DIRECTORY}`, data])
  await docker(['create', '--name', restored, ...etcdCommand(port)])
  await docker(['cp', data, `${restored}:${DATA_DIRECTORY}`])
  return async () => {
    await docker(['start', restored])
    const endpoint = `http://127.0.0.1:${port}`
    await waitForHttpOk(`${endpoint}/health`, 30_000)
    return endpoint
  }
}

export async function startEtcdFromBackup({ prefix }: EtcdRestoreRun, backup: string): Promise<string> {
  const start = await prepareRestoredEtcd(prefix, backup, await allocatePort())
  return start()
}

export async function replaceEtcdWithBackup({ prefix, etcd }: EtcdRestoreRun, backup: string): Promise<void> {
  const [port] = etcd.clientPorts
  if (port === undefined) throw new Error('The etcd cluster has no client port')
  const start = await prepareRestoredEtcd(prefix, backup, port)
  await docker(['rm', '--force', ...etcd.containerNames])
  await start()
}
