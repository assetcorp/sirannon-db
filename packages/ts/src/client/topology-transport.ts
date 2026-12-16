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
import { type EndpointCapabilities, RoutedTransport, TransportLifetime } from './server-capabilities.js'
import { TopologySubscriptionSet } from './topology-subscriptions.js'
import { ConnectionClosedByEndpoint } from './transport/ws-connect.js'
import type { LiveHandlers, RegistryDigestSource, RemoteSubscription, SubscribeOptions, Transport } from './types.js'
import { RemoteError } from './types.js'

function isEndpointUnreachable(err: unknown): boolean {
  if (err instanceof ConnectionClosedByEndpoint) return false
  return err instanceof Error && (err.name !== 'RemoteError' || (err as { code?: string }).code === 'CONNECTION_ERROR')
}

export class TopologyAwareTransport extends RoutedTransport implements Transport {
  private readonly lifetime = new TransportLifetime()
  private readonly endpoints = new WeakMap<Transport, string>()
  private readTransport: Transport | null = null
  private writeTransport: Transport | null = null
  private readTransportRequest: Promise<Transport> | null = null
  private writeTransportRequest: Promise<Transport> | null = null
  private readonly subscriptionSet: TopologySubscriptionSet
  private readonly inFlight = new Map<Transport, number>()
  private currentReadUrl = ''
  private currentWriteUrl = ''

  constructor(
    private readonly databaseId: string,
    private readonly routing: TopologyRouting,
    private readonly onClose: (transport: TopologyAwareTransport) => void,
    private readonly capabilities: EndpointCapabilities,
    private readonly failedEndpoint: (url: string, unreachable: boolean) => void,
  ) {
    super()
    this.subscriptionSet = new TopologySubscriptionSet(databaseId, routing, this.lifetime, (url, refresh) =>
      this.capabilities.read(url, this.lifetime, server => server.registryDigest(refresh)),
    )
  }

  async checkLoadEndpoint(): Promise<void> {
    const transport = await this.getWriteTransport()
    await this.checkSql(transport)
  }

  private endpoint(transport: Transport): string {
    const url = this.endpoints.get(transport)
    if (!url) throw new RemoteError('ROUTING_ERROR', 'The transport has no endpoint')
    return url
  }

  private async checkSql(transport: Transport): Promise<void> {
    const url = this.endpoint(transport)
    try {
      if (!this.capabilities.acceptsSql(url)) {
        await this.capabilities.read(url, this.lifetime, server => server.assertSqlAccepted())
      }
    } catch (error) {
      this.lifetime.assertOpen()
      const timeout = error instanceof RemoteError && error.code === 'TIMEOUT'
      if (shouldRefreshRouting(error) || timeout) this.failedEndpoint(url, timeout || isEndpointUnreachable(error))
      throw error
    }
    this.lifetime.assertOpen()
  }

  async query(sql: string, params?: Params): Promise<QueryResponse> {
    return this.onReadTransport((transport, level) => transport.query(sql, params, level ? { level } : undefined))
  }

  private async onReadTransport<T>(
    read: (transport: Transport, readConcern: ReadConcernLevel | undefined) => Promise<T>,
    statement = true,
  ): Promise<T> {
    const readConcern = this.routing._getReadConcern()
    const transport = await this.getReadTransport(readConcern)
    const endpointUsed = this.endpoint(transport)
    const send = async (target: Transport, level: ReadConcernLevel | undefined) => {
      if (statement) await this.checkSql(target)
      this.lifetime.assertOpen()
      return read(target, level)
    }
    try {
      return await this.use(transport, current => send(current, readConcern))
    } catch (err) {
      const unreachable = isEndpointUnreachable(err)
      if (this.routing._usesCoordinatorDiscovery() && shouldRefreshRouting(err)) {
        if (unreachable && endpointUsed) {
          this.routing._setEndpointAside(endpointUsed)
        }
        await this.lifetime.wait(() => this.routing._refreshClusterRouting(this.databaseId))
        if (this.readTransport === transport) this.clearReadTransport()
        const refreshed = await this.getReadTransport(readConcern)
        return this.use(refreshed, current => send(current, readConcern))
      }
      const closedByEndpoint = err instanceof ConnectionClosedByEndpoint
      if (!unreachable && !closedByEndpoint) throw err
      const writeEndpoint = await this.lifetime.wait(() => this.routing._getWriteEndpoint(this.databaseId))
      if (closedByEndpoint && endpointUsed && endpointUsed !== writeEndpoint) {
        const primary = await this.getWriteTransport()
        return this.use(primary, current => send(current, undefined))
      }
      if (unreachable && endpointUsed && endpointUsed !== writeEndpoint) {
        this.routing._setEndpointAside(endpointUsed)
        if (this.currentReadUrl === endpointUsed) {
          this.clearReadTransport()
        }
        const fallback = await this.getReadTransport()
        return this.use(fallback, current => send(current, undefined))
      }
      throw err
    }
  }

  private clearReadTransport(): void {
    if (this.readTransport) this.retire(this.readTransport)
    this.readTransport = null
    this.currentReadUrl = ''
  }

  private async use<T>(transport: Transport, operation: (current: Transport) => Promise<T>): Promise<T> {
    this.lifetime.assertOpen()
    this.inFlight.set(transport, (this.inFlight.get(transport) ?? 0) + 1)
    try {
      return await operation(transport)
    } finally {
      const count = this.inFlight.get(transport)
      if (count === 1) {
        this.inFlight.delete(transport)
        if (transport !== this.readTransport && transport !== this.writeTransport) transport.close()
      } else if (count) this.inFlight.set(transport, count - 1)
    }
  }

  private retire(transport: Transport): void {
    if (!this.inFlight.has(transport)) transport.close()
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

  async load(
    sql: string,
    paramsBatch: Params[],
    durability?: BulkLoadDurability,
    checkpoint?: boolean,
  ): Promise<LoadResponse> {
    return this.onWriteTransport(transport => transport.load(sql, paramsBatch, durability, checkpoint))
  }

  async checkpoint(): Promise<CheckpointResponse> {
    return this.onWriteTransport(transport => transport.checkpoint(), false)
  }

  private async onWriteTransport<T>(operation: (transport: Transport) => Promise<T>, statement = true): Promise<T> {
    const transport = await this.getWriteTransport()
    const endpointUsed = this.endpoint(transport)
    let sent = false
    try {
      return await this.use(transport, async target => {
        if (statement) await this.checkSql(target)
        this.lifetime.assertOpen()
        sent = true
        return operation(target)
      })
    } catch (err) {
      if (!sent) throw err
      if (this.routing._usesCoordinatorDiscovery() && shouldRefreshRouting(err)) {
        if (isEndpointUnreachable(err) && endpointUsed) this.routing._setEndpointAside(endpointUsed)
        if (this.writeTransport === transport) {
          this.writeTransport = null
          this.currentWriteUrl = ''
          this.retire(transport)
        }
        await this.lifetime.wait(() => this.routing._refreshClusterRouting(this.databaseId))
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
    return this.onReadTransport(
      (transport, level) => transport.queryNamed(name, args, level ? { level } : undefined),
      false,
    )
  }

  async executeNamed(
    name: string,
    args?: Record<string, unknown>,
    writeConcern?: WriteConcern,
  ): Promise<TransactionResponse> {
    return this.onWriteTransport(transport => transport.executeNamed(name, args, writeConcern), false)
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
    this.lifetime.close()
    this.subscriptionSet.closeAll()
    const transports = new Set(this.inFlight.keys())
    if (this.readTransport) transports.add(this.readTransport)
    if (this.writeTransport) transports.add(this.writeTransport)
    this.inFlight.clear()
    for (const transport of transports) transport.close()
    this.readTransport = null
    this.writeTransport = null
    this.onClose(this)
  }

  private async getReadTransport(readConcern?: ReadConcernLevel): Promise<Transport> {
    this.lifetime.assertOpen()

    if (this.readTransportRequest && readConcern === 'linearizable') {
      const transport = await this.readTransportRequest
      this.lifetime.assertOpen()
      return transport
    }
    while (this.readTransportRequest) {
      await this.readTransportRequest.catch(() => undefined)
      this.lifetime.assertOpen()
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
    const endpoint = await this.lifetime.wait(() => this.routing._getReadEndpoint(this.databaseId, readConcern))
    this.lifetime.assertOpen()

    if (this.readTransport && this.currentReadUrl === endpoint) {
      return this.readTransport
    }

    const nextTransport = this.routing._createTransportForEndpoint(endpoint, this.databaseId)
    this.endpoints.set(nextTransport, endpoint)
    const oldTransport = this.readTransport
    this.readTransport = nextTransport
    this.currentReadUrl = endpoint

    if (oldTransport) this.retire(oldTransport)

    return this.readTransport
  }

  private async getWriteTransport(): Promise<Transport> {
    this.lifetime.assertOpen()

    if (this.writeTransportRequest) {
      const transport = await this.writeTransportRequest
      this.lifetime.assertOpen()
      return transport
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
    const endpoint = await this.lifetime.wait(() => this.routing._getWriteEndpoint(this.databaseId))
    this.lifetime.assertOpen()

    if (this.writeTransport && this.currentWriteUrl === endpoint) {
      return this.writeTransport
    }

    const nextTransport = this.routing._createTransportForEndpoint(endpoint, this.databaseId)
    this.endpoints.set(nextTransport, endpoint)
    const oldTransport = this.writeTransport
    this.writeTransport = nextTransport
    this.currentWriteUrl = endpoint

    if (oldTransport) this.retire(oldTransport)

    return this.writeTransport
  }
}
