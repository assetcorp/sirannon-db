import { execFileSync } from 'node:child_process'
import { appendFileSync, copyFileSync, mkdirSync, readFileSync, writeFileSync } from 'node:fs'
import { dirname, join, resolve } from 'node:path'
import { copyBetterSqliteJavaScript } from '../../native/sqlite/better-sqlite3-source.mjs'
import releaseSuites from './release-suites.js'

const { NATIVE_ARTIFACTS: artifacts, RELEASE_VERSION: version, RUNNER_TEMP: temp, GITHUB_OUTPUT: output } = process.env
const destination = join(temp, 'npm-release')
const npm = resolve('node_modules/.bin/npm')
const database = 'packages/ts'
const sqlite = 'native/sqlite/npm/sirannon-sqlite'
const sqlitePackage = '@delali/sirannon-sqlite'
const databasePackage = '@delali/sirannon-db'
const frameworkAdapters = [
  { directory: 'packages/mastra', name: '@delali/sirannon-mastra' },
  { directory: 'packages/langgraph', name: '@delali/sirannon-langgraph' },
]

function prepare(directory, expectedName, fields = {}) {
  const file = join(directory, 'package.json')
  const manifest = JSON.parse(readFileSync(file, 'utf8'))
  if (manifest.name !== expectedName) throw new Error(`Expected ${expectedName} in ${file}`)
  Object.assign(manifest, fields, { version })
  writeFileSync(file, `${JSON.stringify(manifest, null, 2)}\n`)
}

function copyLicences(directory) {
  for (const file of ['LICENSE', 'NOTICE']) copyFileSync(file, join(directory, file))
}

function preparePlatforms(family, root) {
  const dependencies = {}
  const directories = new Set()
  for (const { artifact } of releaseSuites.SUITES[`${family}-platform`].targets) {
    const target = artifact.slice(`sirannon-${family}-`.length)
    const platform = target.replace(/-musl$/, '')
    const directory = join(root, platform)
    const extension = platform.startsWith('win32') ? 'dll' : platform.startsWith('darwin') ? 'dylib' : 'so'
    const binary = family === 'sqlite' ? 'better_sqlite3.node' : `sirannonvfs.${extension}`
    const path = target === platform ? binary : join('musl', binary)
    mkdirSync(dirname(join(directory, path)), { recursive: true })
    copyFileSync(join(artifacts, artifact, binary), join(directory, path))
    if (directories.has(directory)) continue
    const name = `@delali/sirannon-${family}-${platform}`
    dependencies[name] = version
    if (family === 'sqlite') copyLicences(directory)
    prepare(directory, name)
    directories.add(directory)
  }
  return { dependencies, directories: [...directories] }
}

function pack(directory) {
  const [{ filename, name, version: packedVersion }] = JSON.parse(
    execFileSync(npm, ['pack', '--ignore-scripts', '--json', '--pack-destination', destination], {
      cwd: directory,
      encoding: 'utf8',
    }),
  )
  if (packedVersion !== version) throw new Error(`Packed ${name}@${packedVersion}, expected ${version}`)
  return filename
}

mkdirSync(destination)
const vfsPlatforms = preparePlatforms('vfs', 'native/npm')
const sqlitePlatforms = preparePlatforms('sqlite', 'native/sqlite/npm')
copyBetterSqliteJavaScript()
copyLicences(sqlite)
prepare(sqlite, sqlitePackage, { optionalDependencies: sqlitePlatforms.dependencies })
const manifest = JSON.parse(readFileSync(join(database, 'package.json'), 'utf8'))
prepare(database, '@delali/sirannon-db', {
  optionalDependencies: { ...manifest.optionalDependencies, ...vfsPlatforms.dependencies },
  peerDependencies: { ...manifest.peerDependencies, [sqlitePackage]: version },
  devDependencies: { ...manifest.devDependencies, [sqlitePackage]: version },
})
for (const adapter of frameworkAdapters) {
  const adapterManifest = JSON.parse(readFileSync(join(adapter.directory, 'package.json'), 'utf8'))
  copyLicences(adapter.directory)
  prepare(adapter.directory, adapter.name, {
    peerDependencies: { ...adapterManifest.peerDependencies, [databasePackage]: `^${version}` },
    devDependencies: { ...adapterManifest.devDependencies, [databasePackage]: version },
  })
}
const adapterDirectories = frameworkAdapters.map(adapter => adapter.directory)
const tarballs = [
  ...vfsPlatforms.directories,
  ...sqlitePlatforms.directories,
  sqlite,
  database,
  ...adapterDirectories,
].map(pack)
appendFileSync(output, `tarballs=${JSON.stringify(tarballs)}\n`)
