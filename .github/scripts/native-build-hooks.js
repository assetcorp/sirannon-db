const { execFileSync } = require('node:child_process')
const { appendFileSync, existsSync } = require('node:fs')

const hookPaths = ['.pnpmfile.mjs', '.pnpmfile.cjs', 'pnpmfile.cjs']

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
  const config = JSON.parse(execFileSync('pnpm', ['config', 'list', '--json'], { encoding: 'utf8' }))
  const allowed = !hasNativeBuildHooks(scripts) && !hookPaths.some(path => existsSync(path)) && !configuresHooks(config)
  appendFileSync(process.env.GITHUB_OUTPUT, `allowed=${allowed}\n`)
}

module.exports = { configuresHooks, hasNativeBuildHooks, hookPaths }
