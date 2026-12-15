import type { Database } from '@delali/sirannon-db'
import type { RemoteDatabase } from '@delali/sirannon-db/client'

/**
 * A Sirannon database that the saver keeps its checkpoints in: a {@link Database} embedded in this process, or a
 * {@link RemoteDatabase} on a Sirannon server, which the server has to accept SQL for.
 *
 * @public
 */
export type SirannonDatabase = Database | RemoteDatabase

const IN_MEMORY_PATH = ':memory:'
const URI_PREFIX = 'file:'

function decoded(text: string): string {
  try {
    return decodeURIComponent(text)
  } catch {
    return text
  }
}

function isInMemoryPath(path: string): boolean {
  if (path === '' || path === IN_MEMORY_PATH) return true
  if (!path.startsWith(URI_PREFIX)) return false
  const [uri = ''] = path.slice(URI_PREFIX.length).split('#', 1)
  const queryStart = uri.indexOf('?')
  const location = queryStart === -1 ? uri : uri.slice(0, queryStart)
  if (decoded(location) === IN_MEMORY_PATH) return true
  if (queryStart === -1) return false
  return uri
    .slice(queryStart + 1)
    .split('&')
    .some(pair => {
      const equals = pair.indexOf('=')
      return equals !== -1 && decoded(pair.slice(0, equals)) === 'mode' && decoded(pair.slice(equals + 1)) === 'memory'
    })
}

export interface BoundStatement {
  readonly sql: string
  readonly params: unknown[]
}

export interface SqlTarget {
  read<T>(sql: string, params: unknown[]): Promise<T[]>
  write(statements: readonly BoundStatement[]): Promise<void>
}

function isEmbedded(database: SirannonDatabase): database is Database {
  return typeof (database as Partial<Database>).executeTransaction === 'function'
}

function embeddedTarget(database: Database): SqlTarget {
  const { path } = database
  if (isInMemoryPath(path)) {
    throw new TypeError(`SirannonSaver needs a database file, and '${database.id}' is an in-memory database`)
  }
  return {
    read: (sql, params) => database.query(sql, params),
    write: async statements => {
      if (statements.length === 0) return
      await database.executeTransaction(statements)
    },
  }
}

function remoteTarget(database: RemoteDatabase): SqlTarget {
  return {
    read: (sql, params) => database.query(sql, params),
    write: async statements => {
      const [only] = statements
      if (only === undefined) return
      if (statements.length === 1) {
        await database.execute(only.sql, only.params)
        return
      }
      await database.transaction([...statements])
    },
  }
}

export function sqlTarget(database: SirannonDatabase): SqlTarget {
  return isEmbedded(database) ? embeddedTarget(database) : remoteTarget(database)
}
