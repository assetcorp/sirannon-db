import type { BulkLoadDurability, ChangeEvent, Params, ReadConcernLevel, WriteConcern } from '../core/types.js'
import type { CheckpointResponse } from '../server/checkpoint-protocol.js'
import type {
  BatchResponse,
  ExecuteResponse,
  LoadResponse,
  QueryColumnsResponse,
  QueryResponse,
  TransactionResponse,
} from '../server/protocol.js'
import type { TopologyRouting } from './cluster-routing.js'
import { shouldRefreshRouting } from './cluster-routing.js'
import { COLUMN_READS_UNSUPPORTED_MESSAGE, type ColumnQueryRequest } from './column-answers.js'
import { INTERACTIVE_TRANSACTIONS_UNSUPPORTED } from './remote-transaction.js'
import { TopologySubscriptionSet } from './topology-subscriptions.js'
import type {
  LiveHandlers,
  RegistryDigestSource,
  RemoteSubscription,
  SubscribeOptions,
  TransactionChannel,
  Transport,
} from './types.js'
import { RemoteError } from './types.js'

function isEndpointUnreachable(err: unknown): boolean {
  return err instanceof Error && (err.name !== 'RemoteError' || (err as { code?: string }).code === 'CONNECTION_ERROR')
}

export class TopologyAwareTransport implements Transport {
  private closed = false
  private readTransport: Transport | null = null
  private writeTransport: Transport | null = null
  private readTransportRequest: Promise<Transport> | null = null
  private writeTransportRequest: Promise<Transport> | null = null
  private readonly subscriptionSet: TopologySubscriptionSet
  private currentReadUrl = ''
  private currentWriteUrl = ''

  constructor(
    private readonly databaseId: string,
    private readonly routing: TopologyRouting,
    private readonly onClose: (transport: TopologyAwareTransport) => void,
  ) {
    this.subscriptionSet = new TopologySubscriptionSet(databaseId, routing, () => this.assertOpen())
  }

  async query(sql: string, params?: Params): Promise<QueryResponse> {
    return this.onReadTransport((transport, level) => transport.query(sql, params, level ? { level } : undefined))
  }

  private async onReadTransport<T>(
    read: (transport: Transport, readConcern: ReadConcernLevel | undefined) => Promise<T>,
  ): Promise<T> {
    const readConcern = this.routing._getReadConcern()
    const transport = await this.getReadTransport(readConcern)
    const endpointUsed = this.currentReadUrl
    try {
      return await read(transport, readConcern)
    } catch (err) {
      const unreachable = isEndpointUnreachable(err)
      if (this.routing._usesCoordinatorDiscovery() && shouldRefreshRouting(err)) {
        if (unreachable && endpointUsed) {
          this.routing._setEndpointAside(endpointUsed)
        }
        await this.routing._refreshClusterRouting(this.databaseId)
        this.clearReadTransport()
        const refreshed = await this.getReadTransport(readConcern)
        return read(refreshed, readConcern)
      }
      const writeEndpoint = await this.routing._getWriteEndpoint(this.databaseId)
      if (unreachable && endpointUsed && endpointUsed !== writeEndpoint) {
        this.routing._setEndpointAside(endpointUsed)
        if (this.currentReadUrl === endpointUsed) {
          this.clearReadTransport()
        }
        const fallback = await this.getReadTransport()
        return read(fallback, undefined)
      }
      throw err
    }
  }

  private clearReadTransport(): void {
    this.readTransport = null
    this.currentReadUrl = ''
  }

  async execute(sql: string, params?: Params): Promise<ExecuteResponse> {
    return this.onWriteTransport(transport => transport.execute(sql, params))
  }

  async transaction(statements: Array<{ sql: string; params?: Params }>): Promise<TransactionResponse> {
    return this.onWriteTransport(transport => transport.transaction(statements))
  }

  async batch(sql: string, paramsBatch: Params[], writeConcern?: WriteConcern): Promise<BatchResponse> {
    return this.onWriteTransport(transport => transport.batch(sql, paramsBatch, writeConcern))
  }

  async beginTransaction(writeConcern?: WriteConcern): Promise<TransactionChannel> {
    return this.onWriteTransport(transport => {
      if (!transport.beginTransaction) throw new RemoteError('TRANSPORT_ERROR', INTERACTIVE_TRANSACTIONS_UNSUPPORTED)
      return transport.beginTransaction(writeConcern)
    })
  }

  async load(
    sql: string,
    paramsBatch: Params[],
    durability?: BulkLoadDurability,
    checkpoint?: boolean,
  ): Promise<LoadResponse> {
    return this.onWriteTransport(transport => transport.load(sql, paramsBatch, durability, checkpoint))
  }

  async checkpoint(): Promise<CheckpointResponse> {
    return this.onWriteTransport(transport => transport.checkpoint())
  }

  private async onWriteTransport<T>(operation: (transport: Transport) => Promise<T>): Promise<T> {
    const transport = await this.getWriteTransport()
    try {
      return await operation(transport)
    } catch (err) {
      if (this.routing._usesCoordinatorDiscovery() && shouldRefreshRouting(err)) {
        await this.routing._refreshClusterRouting(this.databaseId)
        this.writeTransport = null
        this.currentWriteUrl = ''
      }
      throw err
    }
  }

  async queryWithColumns(sql: string, params?: Params, request?: ColumnQueryRequest): Promise<QueryColumnsResponse> {
    return this.onReadTransport((transport, level) => {
      if (!transport.queryWithColumns) throw new RemoteError('TRANSPORT_ERROR', COLUMN_READS_UNSUPPORTED_MESSAGE)
      const { readConcern: _ignored, ...limits } = request ?? {}
      return transport.queryWithColumns(sql, params, level ? { ...limits, readConcern: { level } } : limits)
    })
  }

  async queryNamed(name: string, args?: Record<string, unknown>): Promise<QueryResponse> {
    return this.onReadTransport((transport, level) => transport.queryNamed(name, args, level ? { level } : undefined))
  }

  async executeNamed(
    name: string,
    args?: Record<string, unknown>,
    writeConcern?: WriteConcern,
  ): Promise<TransactionResponse> {
    return this.onWriteTransport(transport => transport.executeNamed(name, args, writeConcern))
  }

  async liveSubscribe(
    name: string,
    args: Record<string, unknown> | undefined,
    handlers: LiveHandlers,
    registryDigest?: RegistryDigestSource,
  ): Promise<RemoteSubscription> {
    return this.subscriptionSet.subscribeLive(name, args, handlers, registryDigest)
  }

  async subscribe(
    table: string,
    filter: Record<string, unknown> | undefined,
    callback: (event: ChangeEvent) => void,
    options?: SubscribeOptions,
  ): Promise<RemoteSubscription> {
    return this.subscriptionSet.subscribe(table, filter, callback, options)
  }

  async _handleClusterRoutingChanged(): Promise<void> {
    await this.subscriptionSet.handleRoutingChanged()
  }

  close(): void {
    this.closed = true
    const sameTransport = this.readTransport !== null && this.readTransport === this.writeTransport
    this.subscriptionSet.closeAll()
    if (this.readTransport) {
      this.readTransport.close()
      this.readTransport = null
    }
    if (this.writeTransport && !sameTransport) {
      this.writeTransport.close()
    }
    this.writeTransport = null
    this.onClose(this)
  }

  private async getReadTransport(readConcern?: ReadConcernLevel): Promise<Transport> {
    this.assertOpen()

    while (this.readTransportRequest) {
      await this.readTransportRequest.catch(() => undefined)
      this.assertOpen()
    }

    const request = this.resolveReadTransport(readConcern)
    this.readTransportRequest = request
    try {
      return await request
    } finally {
      if (this.readTransportRequest === request) {
        this.readTransportRequest = null
      }
    }
  }

  private async resolveReadTransport(readConcern?: ReadConcernLevel): Promise<Transport> {
    const endpoint = await this.routing._getReadEndpoint(this.databaseId, readConcern)
    this.assertOpen()

    if (this.readTransport && this.currentReadUrl === endpoint) {
      return this.readTransport
    }

    const nextTransport = this.routing._createTransportForEndpoint(endpoint, this.databaseId)
    const oldTransport = this.readTransport
    this.readTransport = nextTransport
    this.currentReadUrl = endpoint

    if (oldTransport) {
      oldTransport.close()
    }

    return this.readTransport
  }

  private async getWriteTransport(): Promise<Transport> {
    this.assertOpen()

    while (this.writeTransportRequest) {
      await this.writeTransportRequest.catch(() => undefined)
      this.assertOpen()
    }

    const request = this.resolveWriteTransport()
    this.writeTransportRequest = request
    try {
      return await request
    } finally {
      if (this.writeTransportRequest === request) {
        this.writeTransportRequest = null
      }
    }
  }

  private async resolveWriteTransport(): Promise<Transport> {
    const endpoint = await this.routing._getWriteEndpoint(this.databaseId)
    this.assertOpen()

    if (this.writeTransport && this.currentWriteUrl === endpoint) {
      return this.writeTransport
    }

    const nextTransport = this.routing._createTransportForEndpoint(endpoint, this.databaseId)
    const oldTransport = this.writeTransport
    this.writeTransport = nextTransport
    this.currentWriteUrl = endpoint

    if (oldTransport) {
      oldTransport.close()
    }

    return this.writeTransport
  }

  private assertOpen(): void {
    if (this.closed) {
      throw new RemoteError('TRANSPORT_ERROR', 'Transport is closed')
    }
  }
}
