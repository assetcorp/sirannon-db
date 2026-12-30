import type { WSConnection } from './ws-connection.js'

const WS_CLOSE_INTERNAL_ERROR = 1011
const RESYNC_REASON = 'A subscription can hold or miss changes of this database, so resume each subscription'

export class DatabaseSockets {
  private readonly sockets = new Map<string, Set<WSConnection>>()
  private readonly databaseIds = new WeakMap<WSConnection, string>()

  add(databaseId: string, conn: WSConnection): void {
    let sockets = this.sockets.get(databaseId)
    if (!sockets) {
      sockets = new Set()
      this.sockets.set(databaseId, sockets)
    }
    sockets.add(conn)
    this.databaseIds.set(conn, databaseId)
  }

  delete(conn: WSConnection): void {
    const id = this.databaseIds.get(conn)
    if (id === undefined) return
    this.databaseIds.delete(conn)
    const sockets = this.sockets.get(id)
    sockets?.delete(conn)
    if (sockets?.size === 0) this.sockets.delete(id)
  }

  forDatabase(databaseId: string): Iterable<WSConnection> {
    return this.sockets.get(databaseId) ?? []
  }

  closeForResync(databaseId: string): void {
    for (const conn of [...this.forDatabase(databaseId)]) conn.close(WS_CLOSE_INTERNAL_ERROR, RESYNC_REASON)
  }
}
