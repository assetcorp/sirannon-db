import { cp, mkdir, readdir, readFile, writeFile } from 'node:fs/promises'
import { createRequire } from 'node:module'
import { join } from 'node:path'

const packageRequire = createRequire(new URL('../packages/ts/package.json', import.meta.url))
const { Etcd3 } = packageRequire('etcd3')
const { version } = packageRequire('./package.json')
const SAVED_RUN_FORMAT = 1
const RECORDS_PER_PAGE = 1000
const RECORDS_PER_WRITE = 64

export function folderOption(name) {
  const at = process.argv.indexOf(name)
  if (at < 0) return
  const folder = process.argv[at + 1]
  if (!folder || folder.startsWith('--')) throw new Error(`Give ${name} a folder`)
  return folder
}

export async function assertEmptyFolder(folder) {
  await mkdir(folder, { recursive: true })
  if ((await readdir(folder)).length) throw new Error(`${folder} must be empty before the run saves into it`)
}

export async function stopVoters(children) {
  await Promise.all(
    children.map(
      child =>
        new Promise(resolve => {
          if (child.exitCode !== null || child.signalCode !== null) {
            resolve()
            return
          }
          child.once('exit', resolve)
          child.kill()
        }),
    ),
  )
}

function keyRange(prefix) {
  const scope = `${prefix.replace(/^\/+/, '').replace(/\/+$/, '')}/`
  return { start: scope, end: `${scope.slice(0, -1)}0` }
}

async function readRecords(client, prefix) {
  const { start, end } = keyRange(prefix)
  const records = []
  let cursor = start
  for (;;) {
    const page = await client.getAll().inRange({ start: cursor, end }).limit(RECORDS_PER_PAGE).exec()
    for (const record of page.kvs) {
      if (record.lease === '0') records.push([record.key.toString('base64'), record.value.toString('base64')])
    }
    if (page.kvs.length < RECORDS_PER_PAGE) return records
    cursor = `${page.kvs.at(-1).key.toString()}\0`
  }
}

export async function saveRun(folder, root, endpoint, run) {
  await cp(root, join(folder, 'data'), { recursive: true })
  const client = new Etcd3({ hosts: endpoint })
  try {
    const records = await readRecords(client, run.prefix)
    await writeFile(join(folder, 'coordinator.json'), JSON.stringify(records))
  } finally {
    client.close()
  }
  await writeFile(join(folder, 'run.json'), JSON.stringify({ format: SAVED_RUN_FORMAT, sirannon: version, ...run }), {
    mode: 0o600,
  })
  console.log(JSON.stringify({ action: 'saved', folder }))
}

export async function restoreRun(folder, root, endpoint, settings) {
  const run = JSON.parse(await readFile(join(folder, 'run.json'), 'utf8'))
  if (run.format !== SAVED_RUN_FORMAT) throw new Error(`${folder} holds an older saved run, so save a new one`)
  for (const [name, value] of Object.entries(settings)) {
    if (run[name] !== value)
      throw new Error(`${folder} was saved with ${name} ${run[name]}, and this run uses ${value}`)
  }
  const client = new Etcd3({ hosts: endpoint })
  try {
    const { start, end } = keyRange(run.prefix)
    if ((await client.getAll().inRange({ start, end }).count()) > 0)
      throw new Error('Restore a saved run into an etcd instance that holds none of its keys')
    await cp(join(folder, 'data'), root, { recursive: true })
    const records = JSON.parse(await readFile(join(folder, 'coordinator.json'), 'utf8'))
    for (let next = 0; next < records.length; next += RECORDS_PER_WRITE) {
      await Promise.all(
        records
          .slice(next, next + RECORDS_PER_WRITE)
          .map(([key, value]) => client.put(Buffer.from(key, 'base64')).value(Buffer.from(value, 'base64'))),
      )
    }
  } finally {
    client.close()
  }
  console.log(JSON.stringify({ action: 'restored', folder, savedBy: run.sirannon }))
  return run
}
