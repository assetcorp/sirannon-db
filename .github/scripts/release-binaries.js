const { execFileSync } = require('node:child_process')
const { createHash } = require('node:crypto')
const { mkdirSync, mkdtempSync, renameSync, rmSync, writeFileSync } = require('node:fs')
const { join } = require('node:path')
const { createNativeInputHasher } = require('./native-release-inputs.js')
const { pagesOf } = require('./proven-suite-runs.js')
const { SUITES } = require('./release-suites.js')

const MAX_BINARY_BYTES = 64 * 1024 * 1024
const repository = process.env.GITHUB_REPOSITORY

function extractVerifiedBinary(directory, artifact, filename) {
  const zip = join(directory, 'download.zip')
  const archive = execFileSync('gh', ['api', `repos/${repository}/actions/artifacts/${artifact.id}/zip`], {
    maxBuffer: MAX_BINARY_BYTES,
    timeout: 60_000,
  })
  const digest = `sha256:${createHash('sha256').update(archive).digest('hex')}`
  if (archive.length !== artifact.size_in_bytes || digest !== artifact.digest) {
    throw new Error(`${artifact.name} failed its recorded checksum`)
  }
  writeFileSync(zip, archive)
  const entries = execFileSync('unzip', ['-Z1', zip], { encoding: 'utf8' })
  if (entries !== `${filename}\n`) throw new Error(`${artifact.name} must contain only ${filename}`)
  const payload = execFileSync('unzip', ['-p', zip, filename], { maxBuffer: MAX_BINARY_BYTES })
  if (payload.length === 0) throw new Error(`${artifact.name} contains an empty binary`)
  const destination = join(directory, artifact.name)
  mkdirSync(destination)
  writeFileSync(join(destination, filename), payload)
  rmSync(zip)
  console.log(`Verified ${artifact.name} (artifact ${artifact.id}, ${digest})`)
}

async function restoreFrom(run, binary, lookup, root) {
  const jobs = await lookup.jobsOf(run)
  const targets = SUITES[`${binary}-platform`].targets
  const artifacts = await pagesOf(`/repos/${repository}/actions/runs/${run.id}/artifacts`, 'artifacts', 5)
  const selected = []
  for (const { artifact: name, job } of targets) {
    const target = name.slice(`sirannon-${binary}-`.length)
    const build = `${job.split(' / ')[0]} / Build ${target}`
    const builders = jobs.filter(
      item => item.name === build && item.status === 'completed' && item.conclusion === 'success',
    )
    if (builders.length !== 1) return false
    const matches = artifacts.filter(
      item =>
        item.name === name &&
        Date.parse(item.created_at) >= Date.parse(builders[0].started_at) &&
        Date.parse(item.created_at) <= Date.parse(builders[0].completed_at),
    )
    const [artifact] = matches
    if (
      matches.length !== 1 ||
      artifact.expired !== false ||
      artifact.workflow_run?.id !== run.id ||
      artifact.workflow_run.head_sha !== run.head_sha ||
      artifact.workflow_run.repository_id !== run.repository.id ||
      artifact.workflow_run.head_repository_id !== run.head_repository.id ||
      !/^sha256:[0-9a-f]{64}$/.test(artifact.digest) ||
      !(artifact.size_in_bytes > 0 && artifact.size_in_bytes <= MAX_BINARY_BYTES)
    )
      return false
    const ext = target.startsWith('darwin-') ? 'dylib' : target.startsWith('win32-') ? 'dll' : 'so'
    selected.push([artifact, binary === 'sqlite' ? 'better_sqlite3.node' : `sirannonvfs.${ext}`])
  }
  const directory = mkdtempSync(join(root, `${binary}-`))
  try {
    for (const [artifact, filename] of selected) extractVerifiedBinary(directory, artifact, filename)
    await lookup.jobsOf(run)
    renameSync(directory, join(root, binary))
    return true
  } finally {
    rmSync(directory, { recursive: true, force: true })
  }
}

async function restoreBinaries(binary, head, lookup) {
  const root = process.env.NATIVE_REUSE_DIRECTORY
  mkdirSync(root, { recursive: true })
  const hash = createNativeInputHasher(binary)
  const required = hash(head)
  const runs = await lookup.runsOf('publish.yml')
  for (const run of runs
    .filter(item => item.status === 'completed' && item.conclusion === 'success')
    .sort((a, b) => b.id - a.id)) {
    try {
      if (hash(run.head_sha) === required && (await restoreFrom(run, binary, lookup, root))) return run
    } catch (error) {
      console.log(`Cannot reuse ${binary} from run ${run.id}: ${error.message}`)
    }
  }
  return null
}

module.exports = { restoreBinaries }
