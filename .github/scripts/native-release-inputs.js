const { execFileSync } = require('node:child_process')
const { createHash } = require('node:crypto')
const { parse } = require('yaml')
const { configuresHooks, hasNativeBuildHooks, sourceOnlyPaths } = require('./native-build-hooks.js')
const { requireCommit } = require('./suite-inputs.js')

const workflows = { vfs: 'streaming-extension.yml', sqlite: 'sirannon-sqlite.yml' }
const git = args => execFileSync('git', args, { encoding: 'utf8', maxBuffer: 32 * 1024 * 1024 })

function packageInputs(lock, binary) {
  const dependencies = lock.importers['packages/ts'].devDependencies
  const sqlite = dependencies['better-sqlite3'].version
  const versions = { 'better-sqlite3': sqlite }
  if (binary === 'sqlite') {
    versions['node-api-headers'] = dependencies['node-api-headers'].version
    versions['node-addon-api'] = lock.snapshots[`better-sqlite3@${sqlite}`].dependencies['node-addon-api']
  }
  return Object.entries(versions).map(([name, version]) => {
    const resolution = lock.packages[`${name}@${version}`]?.resolution
    if (!/^\d+\.\d+\.\d+$/.test(version) || !/^sha512-[A-Za-z0-9+/]+=*$/.test(resolution?.integrity ?? '')) {
      throw new Error(`Cannot establish the source of ${name}@${version}`)
    }
    return [name, version, resolution]
  })
}

function createNativeInputHasher(binary) {
  const hashes = new Map()
  const dependencies = new Map()
  return commit => {
    requireCommit(commit)
    if (hashes.has(commit)) return hashes.get(commit)
    const read = path => git(['show', `${commit}:${path}`])
    const workflowPath = `.github/workflows/${workflows[binary]}`
    const workflow = parse(read(workflowPath))
    const caller = parse(read('.github/workflows/publish.yml')).jobs[binary === 'sqlite' ? 'sqlite' : 'extension']
    if (caller?.uses !== `./${workflowPath}`) throw new Error('Unsupported native build workflow')
    if (configuresHooks(parse(read('pnpm-workspace.yaml'))) || /pnpmfile/i.test(read('.npmrc'))) {
      throw new Error('Configured pnpm hooks require a source build')
    }
    const lockId = git(['rev-parse', `${commit}:pnpm-lock.yaml`]).trim()
    if (!dependencies.has(lockId)) {
      const lock = parse(read('pnpm-lock.yaml'))
      if (lock.patchedDependencies || lock.pnpmfileChecksum)
        throw new Error('Custom pnpm inputs require a source build')
      dependencies.set(lockId, packageInputs(lock, binary))
    }
    const manifest = JSON.parse(read('packages/ts/package.json'))
    if (hasNativeBuildHooks(manifest.scripts) || git(['ls-tree', '-r', commit, '--', ...sourceOnlyPaths])) {
      throw new Error('Native builds with pnpm hooks require a source build')
    }
    const tracked = git([
      'ls-tree',
      '-r',
      '-z',
      commit,
      '--',
      `native/${binary}/`,
      '.github/actions/native-binary/',
      '.github/scripts/native-build-key.mjs',
      'pnpm-workspace.yaml',
      '.npmrc',
      '.pnpmfile.cjs',
      'pnpmfile.cjs',
      'patches/',
    ])
    const script = manifest.scripts[`build:${binary}`]
    if (script !== `node ../../native/${binary}/build.mjs` || !workflow.jobs.build)
      throw new Error('Unsupported native build inputs')
    for (const step of workflow.jobs.build.steps) {
      if (step.uses === './.github/actions/native-binary') delete step.with['from-source']
    }
    const inputs = [
      tracked,
      script,
      JSON.parse(read('package.json')).packageManager,
      dependencies.get(lockId),
      workflow.env,
      workflow.defaults,
      workflow.jobs.build,
    ]
    const hash = createHash('sha256').update(JSON.stringify(inputs)).digest('hex')
    hashes.set(commit, hash)
    return hash
  }
}

module.exports = { createNativeInputHasher }
