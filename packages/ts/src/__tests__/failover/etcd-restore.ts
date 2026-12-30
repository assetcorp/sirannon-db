import { join } from 'node:path'
import { allocatePort, docker, ETCD_IMAGE, type EtcdClusterHandle, waitForHttpOk } from './docker.js'

const BACKUP_FILE = '/backup.db'
const RESTORED_DIRECTORY = '/restored'

export async function saveEtcdBackup(etcd: EtcdClusterHandle, directory: string): Promise<string> {
  const [member] = etcd.containerNames
  if (member === undefined) throw new Error('The etcd cluster has no member')
  const backup = join(directory, 'etcd-backup.db')
  await docker(['exec', member, '/usr/local/bin/etcdctl', 'snapshot', 'save', BACKUP_FILE])
  await docker(['cp', `${member}:${BACKUP_FILE}`, backup])
  return backup
}

export async function startEtcdFromBackup(namePrefix: string, backup: string): Promise<string> {
  const restore = `${namePrefix}-etcd-restore`
  const restored = `${namePrefix}-etcd-restored`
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
    '--data-dir',
    RESTORED_DIRECTORY,
  ])
  await docker(['cp', backup, `${restore}:${BACKUP_FILE}`])
  await docker(['start', '--attach', restore])
  await docker(['cp', `${restore}:${RESTORED_DIRECTORY}`, data])

  const port = await allocatePort()
  await docker([
    'create',
    '--name',
    restored,
    '-p',
    `127.0.0.1:${port}:2379`,
    ETCD_IMAGE,
    '/usr/local/bin/etcd',
    '--data-dir',
    RESTORED_DIRECTORY,
    '--listen-client-urls',
    'http://0.0.0.0:2379',
    '--advertise-client-urls',
    `http://${restored}:2379`,
  ])
  await docker(['cp', data, `${restored}:${RESTORED_DIRECTORY}`])
  await docker(['start', restored])
  const endpoint = `http://127.0.0.1:${port}`
  await waitForHttpOk(`${endpoint}/health`, 30_000)
  return endpoint
}
