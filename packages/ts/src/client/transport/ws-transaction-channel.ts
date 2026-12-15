import { encodeTaggedValues } from '../../core/cdc/encoding.js'
import type { Params, WriteConcern } from '../../core/types.js'
import type { StatementResponse, WSClientMessage } from '../../server/protocol.js'
import type { TransactionChannel } from '../types.js'
import { RemoteError } from '../types.js'

const CONNECTION_LOST_CODES = new Set(['CONNECTION_ERROR', 'TRANSPORT_ERROR'])

/**
 * What the transaction channels of one WebSocket transport need from it: a connection, the socket that is open now,
 * and a way to send a request on that socket.
 *
 * @internal
 */
export interface TransactionSocketAccess {
  connect(): Promise<void>
  socket(): object | null
  request<T>(message: WSClientMessage): Promise<T>
  nextId(): string
}

type SocketRequest = <T>(message: WSClientMessage) => Promise<T>

function connectionLost(): RemoteError {
  return new RemoteError(
    'CONNECTION_ERROR',
    'The connection that held the transaction closed, so the server rolled the transaction back',
  )
}

function transactionEnded(): RemoteError {
  return new RemoteError('TRANSACTION_CLOSED', 'This transaction has already committed or rolled back')
}

class WebSocketTransactionChannel implements TransactionChannel {
  private ended = false

  constructor(
    private readonly send: SocketRequest,
    private readonly nextId: () => string,
    private readonly release: () => void,
  ) {}

  statement(sql: string, params?: Params): Promise<StatementResponse> {
    if (this.ended) return Promise.reject(transactionEnded())
    const encoded = encodeTaggedValues(params) as Params | undefined
    return this.send<StatementResponse>({ type: 'statement', id: this.nextId(), sql, params: encoded })
  }

  commit(): Promise<void> {
    if (this.ended) return Promise.reject(transactionEnded())
    return this.end('commit')
  }

  async rollback(): Promise<void> {
    if (this.ended) return
    try {
      await this.end('rollback')
    } catch (err) {
      if (!(err instanceof RemoteError) || !CONNECTION_LOST_CODES.has(err.code)) throw err
    }
  }

  private async end(type: 'commit' | 'rollback'): Promise<void> {
    this.ended = true
    try {
      await this.send<unknown>({ type, id: this.nextId() })
    } finally {
      this.release()
    }
  }
}

/**
 * Opens the interactive transactions of one WebSocket transport one at a time, because the server holds one open
 * transaction per socket, and binds each one to the socket that opened it.
 *
 * @internal
 */
export class WebSocketTransactions {
  private lane: Promise<void> = Promise.resolve()

  constructor(private readonly access: TransactionSocketAccess) {}

  /**
   * Opens a transaction once the transaction before it has ended.
   *
   * @param writeConcern - The acknowledgements that the server waits for before it confirms the commit.
   * @returns The open transaction, whose requests fail with `CONNECTION_ERROR` once its socket has closed.
   */
  async begin(writeConcern?: WriteConcern): Promise<TransactionChannel> {
    const release = await this.turn()
    try {
      await this.access.connect()
      const socket = this.access.socket()
      const send: SocketRequest = message =>
        socket !== null && this.access.socket() === socket
          ? this.access.request(message)
          : Promise.reject(connectionLost())
      await send<unknown>({ type: 'begin', id: this.access.nextId(), ...(writeConcern ? { writeConcern } : {}) })
      return new WebSocketTransactionChannel(send, () => this.access.nextId(), release)
    } catch (err) {
      release()
      throw err
    }
  }

  private turn(): Promise<() => void> {
    let release: () => void = () => {}
    const turnEnds = new Promise<void>(resolve => {
      release = resolve
    })
    const previous = this.lane
    this.lane = previous.then(() => turnEnds)
    return previous.then(() => release)
  }
}
