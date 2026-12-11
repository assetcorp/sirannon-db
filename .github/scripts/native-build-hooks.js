const { execFileSync } = require('node:child_process')
const { appendFileSync, existsSync } = require('node:fs')

const sourceOnlyPaths = [
  '.pnpmfile.mjs',
  '.pnpmfile.cjs',
  'pnpmfile.cjs',
  'packages/pnpm-workspace.yaml',
  'packages/ts/pnpm-workspace.yaml',
  'packages/.npmrc',
  'packages/ts/.npmrc',
]

function hasNativeBuildHooks(scripts) {
  return ['vfs', 'sqlite', 'expo-sqlcipher'].some(binary =>
    ['pre', 'post'].some(prefix => Object.hasOwn(scripts, `${prefix}build:${binary}`)),
  )
}

function configuresHooks(config) {
  return Object.keys(config).some(key => /^(?:global-?pnpmfile|pnpmfile|config-?dependencies)$/i.test(key))
}

if (require.main === module) {
  const scripts = require('../../packages/ts/package.json').scripts
  let allowed = !hasNativeBuildHooks(scripts) && !sourceOnlyPaths.some(path => existsSync(path))
  if (allowed) {
    const config = execFileSync('pnpm', ['config', 'list', '--json'], { cwd: 'packages/ts', encoding: 'utf8' })
    allowed = !configuresHooks(JSON.parse(config))
  }
  appendFileSync(process.env.GITHUB_OUTPUT, `allowed=${allowed}\n`)
}

module.exports = { configuresHooks, hasNativeBuildHooks, sourceOnlyPaths }
