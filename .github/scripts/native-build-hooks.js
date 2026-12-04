const hookPaths = ['.pnpmfile.mjs', '.pnpmfile.cjs', 'pnpmfile.cjs']

function hasNativeBuildHooks(scripts) {
  return ['vfs', 'sqlite', 'expo-sqlcipher'].some(binary =>
    ['pre', 'post'].some(prefix => Object.hasOwn(scripts, `${prefix}build:${binary}`)),
  )
}

module.exports = { hasNativeBuildHooks, hookPaths }
