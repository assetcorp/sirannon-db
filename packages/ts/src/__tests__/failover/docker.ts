import { execFile } from 'node:child_process'
import { readFileSync } from 'node:fs'
import { createServer } from 'node:net'
import { promisify } from 'node:util'

const execFileAsync = promisify(execFile)

export interface DockerRunResult {
  stdout: string
  stderr: string
}

export interface EtcdClusterHandle {
  networkName: string
  containerNames: string[]
  clientPorts: number[]
  endpoints: string[]
}

export interface ToxiproxyContainerHandle {
  containerName: string
  apiPort: number
  listenHost: string
  upstreamHost: string
}

const LOOPBACK_HOST = '127.0.0.1'
const DOCKER_DESKTOP_HOST_ALIAS = 'host.docker.internal'
const LISTEN_PORT_FLOOR = 10_000
const LISTEN_PORT_CEILING = 32_767
const PORTS_THAT_FETCH_REFUSES = new Set([10_080])
const LINUX_EPHEMERAL_PORT_RANGE_FILE = '/proc/sys/net/ipv4/ip_local_port_range'

const handedOutPorts = new Set<number>()
const ephemeralPortRange = readEphemeralPortRange()
let nextListenPortOffset = Math.floor(Math.random() * (LISTEN_PORT_CEILING - LISTEN_PORT_FLOOR + 1))

export const ETCD_IMAGE = 'gcr.io/etcd-development/etcd:v3.6.0'
const TOXIPROXY_IMAGE = 'ghcr.io/shopify/toxiproxy:2.12.0'

export async function docker(args: string[], timeoutMs = 60_000): Promise<DockerRunResult> {
  try {
    const { stdout, stderr } = await execFileAsync('docker', args, {
      timeout: timeoutMs,
      maxBuffer: 1024 * 1024 * 8,
    })
    return { stdout, stderr }
  } catch (err: unknown) {
    const details = commandErrorDetails(err)
    throw new Error(`docker ${args.join(' ')} failed${details}`)
  }
}

export async function ensureFailoverImages(): Promise<void> {
  await ensureImage(ETCD_IMAGE)
  await ensureImage(TOXIPROXY_IMAGE)
}

export async function startEtcdCluster(namePrefix: string): Promise<EtcdClusterHandle> {
  const networkName = `${namePrefix}-etcd-net`
  const clientPorts = await allocatePorts(3)
  const containerNames = ['etcd1', 'etcd2', 'etcd3'].map(name => `${namePrefix}-${name}`)
  const initialCluster = containerNames
    .map((containerName, index) => `etcd${index + 1}=http://${containerName}:2380`)
    .join(',')

  await docker(['network', 'create', networkName])

  for (let index = 0; index < containerNames.length; index++) {
    const containerName = containerNames[index]
    const clientPort = clientPorts[index]
    if (!containerName || clientPort === undefined) {
      throw new Error('Invalid etcd cluster allocation')
    }

    await docker(
      [
        'run',
        '--detach',
        '--rm',
        '--name',
        containerName,
        '--network',
        networkName,
        '-p',
        `127.0.0.1:${clientPort}:2379`,
        ETCD_IMAGE,
        '/usr/local/bin/etcd',
        '--name',
        `etcd${index + 1}`,
        '--data-dir',
        '/etcd-data',
        '--listen-client-urls',
        'http://0.0.0.0:2379',
        '--advertise-client-urls',
        `http://${containerName}:2379`,
        '--listen-peer-urls',
        'http://0.0.0.0:2380',
        '--initial-advertise-peer-urls',
        `http://${containerName}:2380`,
        '--initial-cluster',
        initialCluster,
        '--initial-cluster-state',
        'new',
        '--initial-cluster-token',
        namePrefix,
      ],
      30_000,
    )
  }

  const handle = {
    networkName,
    containerNames,
    clientPorts,
    endpoints: clientPorts.map(port => `http://127.0.0.1:${port}`),
  }
  await waitForEtcdHealthy(handle, 30_000)
  return handle
}

export async function waitForEtcdHealthy(etcd: EtcdClusterHandle, timeoutMs: number): Promise<void> {
  await Promise.all(etcd.endpoints.map(endpoint => waitForHttpOk(`${endpoint}/health`, timeoutMs)))
}

export async function startToxiproxyContainer(
  namePrefix: string,
  proxyPorts: number[],
): Promise<ToxiproxyContainerHandle> {
  const apiPort = await allocatePort()
  const containerName = `${namePrefix}-toxiproxy`
  const sharesHostNetwork = process.platform === 'linux'
  const placementArgs = sharesHostNetwork
    ? ['--network', 'host', TOXIPROXY_IMAGE, `-host=${LOOPBACK_HOST}`, `-port=${apiPort}`]
    : [
        '--add-host',
        `${DOCKER_DESKTOP_HOST_ALIAS}:host-gateway`,
        '-p',
        `${LOOPBACK_HOST}:${apiPort}:8474`,
        ...proxyPorts.flatMap(port => ['-p', `${LOOPBACK_HOST}:${port}:${port}`]),
        TOXIPROXY_IMAGE,
      ]

  await docker(['run', '--detach', '--rm', '--name', containerName, ...placementArgs], 30_000)
  await waitForHttpOk(`http://${LOOPBACK_HOST}:${apiPort}/version`, 30_000)
  return {
    containerName,
    apiPort,
    listenHost: sharesHostNetwork ? LOOPBACK_HOST : '0.0.0.0',
    upstreamHost: sharesHostNetwork ? LOOPBACK_HOST : DOCKER_DESKTOP_HOST_ALIAS,
  }
}

export async function pauseContainer(containerName: string): Promise<void> {
  await docker(['pause', containerName], 30_000)
}

export async function unpauseContainer(containerName: string): Promise<void> {
  const state = await docker(['inspect', '--format', '{{.State.Paused}}', containerName], 15_000)
  if (state.stdout.trim() === 'true') {
    await docker(['unpause', containerName], 30_000)
  }
}

export async function cleanupDockerResources(handles: { containers: string[]; networks: string[] }): Promise<void> {
  if (handles.containers.length > 0) {
    await docker(['rm', '-f', ...handles.containers], 30_000).catch(() => undefined)
  }
  for (const network of handles.networks) {
    await docker(['network', 'rm', network], 30_000).catch(() => undefined)
  }
  const [leftoverContainers, leftoverNetworks] = await Promise.all([
    existingContainers(handles.containers),
    existingNetworks(handles.networks),
  ])
  if (leftoverContainers.length > 0 || leftoverNetworks.length > 0) {
    throw new Error(
      `Docker cleanup left resources: containers=[${leftoverContainers.join(', ')}] networks=[${leftoverNetworks.join(
        ', ',
      )}]`,
    )
  }
}

export async function cleanupRunResources(runPrefix: string): Promise<void> {
  const prefix = `${runPrefix}-`
  const [containers, networks] = await Promise.all([
    docker(['ps', '--all', '--format', '{{.Names}}'], 15_000),
    docker(['network', 'ls', '--format', '{{.Name}}'], 15_000),
  ])
  await cleanupDockerResources({
    containers: namesStartingWith(containers.stdout, prefix),
    networks: namesStartingWith(networks.stdout, prefix),
  })
}

function namesStartingWith(listing: string, prefix: string): string[] {
  return listing
    .split(/\r?\n/)
    .map(line => line.trim())
    .filter(line => line.startsWith(prefix))
}

export async function allocatePorts(count: number): Promise<number[]> {
  const ports: number[] = []
  while (ports.length < count) {
    ports.push(await allocatePort())
  }
  return ports
}

export async function allocatePort(): Promise<number> {
  const candidates = LISTEN_PORT_CEILING - LISTEN_PORT_FLOOR + 1
  for (let attempt = 0; attempt < candidates; attempt++) {
    const port = LISTEN_PORT_FLOOR + ((nextListenPortOffset + attempt) % candidates)
    if (handedOutPorts.has(port) || ephemeralPortRange.includes(port) || PORTS_THAT_FETCH_REFUSES.has(port)) continue
    if (!(await loopbackPortIsFree(port))) continue
    nextListenPortOffset = (port - LISTEN_PORT_FLOOR + 1) % candidates
    handedOutPorts.add(port)
    return port
  }
  throw new Error(`No free loopback port remains between ${LISTEN_PORT_FLOOR} and ${LISTEN_PORT_CEILING}`)
}

function loopbackPortIsFree(port: number): Promise<boolean> {
  return new Promise(resolve => {
    const server = createServer()
    server.once('error', () => resolve(false))
    server.listen(port, LOOPBACK_HOST, () => {
      server.close(closeErr => resolve(closeErr === undefined))
    })
  })
}

function readEphemeralPortRange(): { includes(port: number): boolean } {
  let first = Number.POSITIVE_INFINITY
  let last = Number.NEGATIVE_INFINITY
  try {
    const [low, high] = readFileSync(LINUX_EPHEMERAL_PORT_RANGE_FILE, 'utf8').trim().split(/\s+/).map(Number)
    if (low !== undefined && high !== undefined && Number.isInteger(low) && Number.isInteger(high)) {
      first = low
      last = high
    }
  } catch {}
  return { includes: port => port >= first && port <= last }
}

export function failoverRunPrefix(): string {
  const suffix = `${process.pid}-${Date.now().toString(36)}`
  return `sirannon-failover-${suffix}`
}

async function ensureImage(image: string): Promise<void> {
  const images = await docker(['images', '--format', '{{.Repository}}:{{.Tag}}'], 15_000)
  const localImages = new Set(images.stdout.split(/\r?\n/).filter(line => line.trim() !== ''))
  if (!localImages.has(image)) {
    await docker(['pull', image], 180_000)
  }
}

async function existingContainers(containerNames: readonly string[]): Promise<string[]> {
  if (containerNames.length === 0) return []
  const expected = new Set(containerNames)
  const result = await docker(['ps', '--all', '--format', '{{.Names}}'], 15_000)
  return result.stdout
    .split(/\r?\n/)
    .map(line => line.trim())
    .filter(line => line !== '' && expected.has(line))
}

async function existingNetworks(networkNames: readonly string[]): Promise<string[]> {
  if (networkNames.length === 0) return []
  const expected = new Set(networkNames)
  const result = await docker(['network', 'ls', '--format', '{{.Name}}'], 15_000)
  return result.stdout
    .split(/\r?\n/)
    .map(line => line.trim())
    .filter(line => line !== '' && expected.has(line))
}

export async function waitForHttpOk(url: string, timeoutMs: number): Promise<void> {
  const deadline = Date.now() + timeoutMs
  let lastError: Error | null = null

  while (Date.now() < deadline) {
    try {
      const response = await fetch(url)
      if (response.ok) return
      lastError = new Error(`${url} returned ${response.status}`)
    } catch (err: unknown) {
      lastError = err instanceof Error ? err : new Error(String(err))
    }
    await sleep(100)
  }

  throw lastError ?? new Error(`Timed out waiting for ${url}`)
}

function commandErrorDetails(err: unknown): string {
  if (typeof err !== 'object' || err === null) {
    return `: ${String(err)}`
  }
  const error = err as {
    message?: string
    stdout?: string | Buffer
    stderr?: string | Buffer
  }
  const parts = [error.message, toText(error.stdout), toText(error.stderr)].filter(part => part && part.trim() !== '')
  return parts.length > 0 ? `: ${parts.join('\n')}` : ''
}

function toText(value: string | Buffer | undefined): string {
  if (value === undefined) return ''
  return Buffer.isBuffer(value) ? value.toString('utf8') : value
}

function sleep(ms: number): Promise<void> {
  return new Promise(resolve => {
    const timer = setTimeout(resolve, ms) as ReturnType<typeof setTimeout> & {
      unref?: () => void
    }
    timer.unref?.()
  })
}
