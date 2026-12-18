import { readdir, rm } from 'node:fs/promises'
import { basename, dirname, join, resolve } from 'node:path'

const UUID = '[a-f0-9]{8}-[a-f0-9]{4}-4[a-f0-9]{3}-[89ab][a-f0-9]{3}-[a-f0-9]{12}'
const LEFTOVER_KINDS = [
  `pages-incoming-${UUID}(?:\\.part|-wal|-shm)?`,
  `upgrade-${UUID}(?:-wal|-shm|-journal)?`,
  `pages-copy-${UUID}`,
  `pages-local\\.${UUID}`,
  `pages-${UUID}(?:\\.${UUID})?`,
  `pages-(?<saved>[a-f0-9]{32})(?<suffix>\\.json|\\.${UUID})?`,
].join('|')
const LEFTOVER = new RegExp(`^(?:${LEFTOVER_KINDS})$`)
const LEFTOVER_TAIL = new RegExp(`\\.(?:${LEFTOVER_KINDS})$`)

const listings = new Map<string, Set<string>>()
const reading = new Map<string, Promise<Set<string>>>()

function listing(directory: string) {
  const listed = listings.get(directory)
  if (listed) return listed
  let pending = reading.get(directory)
  if (!pending) {
    pending = readdir(directory)
      .then(all => {
        const names = new Set(all.filter(name => LEFTOVER_TAIL.test(name)))
        listings.set(directory, names)
        return names
      })
      .finally(() => reading.delete(directory))
    reading.set(directory, pending)
  }
  return pending
}

function stale(rest: string, keep: ReadonlySet<string>) {
  const match = LEFTOVER.exec(rest)
  if (!match) return false
  const saved = match.groups?.saved
  if (!saved) return true
  const suffix = match.groups?.suffix
  return !keep.has(saved) || (suffix !== undefined && suffix !== '.json')
}

/**
 * Records that this process saved a snapshot beside a database, so that a later start of the database's group removes
 * it once the group no longer needs it, even when the process never restarts.
 * @param db - The database path.
 * @param id - The ID of the saved snapshot.
 * @internal
 */
export function noteSavedPages(db: string, id: string) {
  const path = resolve(db)
  const name = `${basename(path)}.pages-${id}`
  const names = listings.get(dirname(path))
  names?.add(name)
  names?.add(`${name}.json`)
}

/**
 * Removes the files that a crash or an aborted upgrade left beside a database, keeping the database, its journal
 * files, its installation receipt, its rolled-back changes, and the saved snapshots that the group still needs.
 * The first call for a directory lists it once for the whole process, and later calls read that list, because each
 * transfer that this process starts removes its own files, so only a saved snapshot can outlive it.
 * @param db - The database path.
 * @param keep - The IDs of the saved snapshots that the group state still names.
 * @internal
 */
export async function removePageLeftovers(db: string, keep: readonly (string | null | undefined)[]) {
  if (!db || db === ':memory:' || db.startsWith('file:')) return
  const path = resolve(db)
  const needed = new Set(keep.filter((id): id is string => !!id))
  const directory = dirname(path)
  const prefix = `${basename(path)}.`
  const names = await listing(directory)
  for (const name of [...names]) {
    if (!name.startsWith(prefix) || !stale(name.slice(prefix.length), needed)) continue
    await rm(join(directory, name), { force: true })
    names.delete(name)
  }
}
