import type { Database } from '@delali/sirannon-db'
import type { RemoteDatabase } from '@delali/sirannon-db/client'

/**
 * A Sirannon database that the saver keeps its checkpoints in: a {@link Database} embedded in this process, or a
 * {@link RemoteDatabase} on a Sirannon server, which the server has to accept SQL for.
 *
 * @public
 */
export type SirannonDatabase = Database | RemoteDatabase

const IN_MEMORY_PATH = /^(?:file:)?:memory:/
const IN_MEMORY_URI_MODE = /^file:.*[?&]mode=memory(?:&|$)/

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
  if (path === '' || IN_MEMORY_PATH.test(path) || IN_MEMORY_URI_MODE.test(path)) {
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
