import { spawn } from 'node:child_process'
import {
  lstatSync,
  mkdirSync,
  mkdtempSync,
  readdirSync,
  readFileSync,
  rmSync,
  statfsSync,
  writeFileSync,
} from 'node:fs'
import { homedir, tmpdir } from 'node:os'
import { join } from 'node:path'
import { fileURLToPath } from 'node:url'

const [tool, ...args] = process.argv.slice(2)
if (tool !== 'nx' && tool !== 'turbo') throw new Error('Expected nx or turbo')
const uid = process.getuid?.()
const grouped = process.platform !== 'win32'
const root = join(tmpdir(), `workspace-jobs-${uid ?? 'local'}`)
mkdirSync(root, { mode: 0o700, recursive: true })
const owner = lstatSync(root)
if (!owner.isDirectory() || (uid !== undefined && (owner.uid !== uid || (owner.mode & 0o077) !== 0))) {
  throw new Error(`Expected a private temporary directory at ${root}`)
}

function exited(pid) {
  try {
    process.kill(pid, 0)
    return false
  } catch (error) {
    return error.code === 'ESRCH'
  }
}

function collect(directory) {
  try {
    if (!lstatSync(directory).isDirectory()) return
    const receipt = join(directory, 'owner')
    const info = lstatSync(receipt)
    if (!info.isFile() || info.uid !== uid || info.size > 20) return
    const record = readFileSync(receipt, 'utf8')
    if (!/^[1-9]\d{0,8} [1-9]\d{0,8}$/.test(record)) return
    const [parent, child] = record.split(' ').map(Number)
    if (exited(parent) && exited(child) && exited(-child)) {
      rmSync(directory, { recursive: true, force: true })
    }
  } catch (error) {
    if (error.code !== 'ENOENT') console.warn(error.message)
  }
}

if (grouped) {
  for (const name of readdirSync(root)) {
    if (/^job-[a-zA-Z0-9]{6}$/.test(name)) collect(join(root, name))
  }
}

if (args.length === 1 && args[0] === '--sweep-jobs') process.exit(0)

const entry = fileURLToPath(import.meta.resolve(tool))
const policy = join(homedir(), '.config', 'workspace-disk.json')
try {
  const { minimumGB, targetGB, reserveGB = 0 } = JSON.parse(readFileSync(policy, 'utf8'))
  if (!Number.isSafeInteger(reserveGB) || reserveGB < 0) throw new Error(`Invalid reserve in ${policy}`)
  if (!Number.isSafeInteger(minimumGB) || minimumGB <= 0 || !Number.isSafeInteger(targetGB) || targetGB < minimumGB) {
    throw new Error(`Invalid disk limits in ${policy}`)
  }
  const { bavail, bsize } = statfsSync('.')
  const freeGB = Math.floor((bavail * bsize) / 1e9)
  if (freeGB < targetGB) {
    console.warn(`Disk space available is ${freeGB} GB. Target is ${targetGB} GB.`)
  }
  if (
    freeGB - reserveGB < minimumGB &&
    args.some(arg => /^(build|test)(:|$)/.test(arg)) &&
    !args.some(arg => /^--dry(-run)?(=|$)/.test(arg))
  ) {
    throw new Error(`Builds and tests require ${minimumGB + reserveGB} GB free on this machine.`)
  }
} catch (error) {
  if (error.code !== 'ENOENT') throw error
}

const directory = mkdtempSync(join(root, 'job-'))
const work = join(directory, 'tmp')
mkdirSync(work, { mode: 0o700 })
const env = { ...process.env, TMPDIR: work, TEMP: work, TMP: work }
const cache = join(homedir(), '.cache')
env.MONGOMS_DOWNLOAD_DIR ||= join(cache, 'mongodb-binaries')
env.REDISMS_DOWNLOAD_DIR ||= join(cache, 'redis-binaries', process.platform, process.arch)

const child = spawn(process.execPath, [entry, ...args], {
  env,
  detached: grouped,
  stdio: 'inherit',
})
let interrupted
const pid = child.pid
if (pid) {
  writeFileSync(join(directory, 'owner'), `${process.pid} ${pid}`)
  for (const signal of ['SIGINT', 'SIGTERM', 'SIGHUP']) {
    process.once(signal, () => {
      interrupted = signal
      try {
        process.kill(grouped ? -pid : pid, signal)
      } catch (error) {
        if (error.code !== 'ESRCH') throw error
      }
    })
  }
}
child.once('error', error => console.error(error.message))
child.once('close', (code, signal) => {
  const reason = interrupted ?? signal
  process.exitCode = reason ? (reason === 'SIGINT' ? 130 : 1) : (code ?? 1)
  if (!pid || !grouped || exited(-pid)) {
    rmSync(directory, { recursive: true, force: true, maxRetries: 3 })
  }
})
