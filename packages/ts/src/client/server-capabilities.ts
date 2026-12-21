import { SQL_QUERY_CAPABILITY } from '../server/capabilities.js'
import { DEFAULT_HTTP_REQUEST_TIMEOUT_MS, type RequestIdentity } from './http-json.js'
import type { CapabilityReport } from './sync-capabilities.js'
import { fetchCapabilityReport } from './sync-capabilities.js'
import { RemoteError } from './types.js'

export abstract class RoutedTransport {
  abstract checkLoadEndpoint(): Promise<void>
}

/**
 * The message that the client throws when the server accepts no SQL over the network.
 *
 * @internal
 */
export const SQL_REFUSED_MESSAGE =
  'This server does not accept SQL over the network. Call a registered operation by name, or start the server with acceptSql: true.'

/**
 * The capability checks that the client performs before a remote database sends a statement.
 *
 * @public
 */
export interface ServerCapabilityCheck {
  /**
   * Resolves when the server announces that it accepts SQL over the network, or when it serves no `GET /capabilities`
   * because it predates the capability report, and throws `SQL_NOT_ACCEPTED` when the report leaves SQL out.
   */
  assertSqlAccepted(): Promise<void>
  /**
   * Returns `true` while the capability report that the client last read announces that the server accepts SQL, so
   * that a remote database can send a statement without waiting on {@link ServerCapabilityCheck.assertSqlAccepted}.
   * A check without this method makes every statement wait on that call.
   */
  knownToAcceptSql?(): boolean
  /** Returns the digest of the server's operation registry, or `undefined` when the server announces none. */
  registryDigest(refresh?: boolean): Promise<string | undefined>
  /** Cancels the capability request in flight, which the remote database calls when it closes. */
  close?(): void
}

/**
 * Fetches and caches the capability report that a server announces.
 *
 * @internal
 */
export class ServerCapabilities implements ServerCapabilityCheck {
  private pending: Promise<CapabilityReport> | null = null
  private acceptsSql = false
  private readonly lifetime = new AbortController()

  constructor(
    private readonly resolveUrl: () => string | Promise<string>,
    private readonly identity: RequestIdentity,
    private readonly requestTimeoutMs: number = DEFAULT_HTTP_REQUEST_TIMEOUT_MS,
  ) {}

  /** Cancels the capability request in flight and fails every later check with `TRANSPORT_ERROR`. */
  close(): void {
    this.lifetime.abort()
    this.pending = null
    this.acceptsSql = false
  }

  /**
   * Returns whether the report that the client last read announces SQL, which stays `false` while a report is in
   * flight and after the client closes.
   *
   * @returns `true` when a statement can skip waiting on {@link ServerCapabilities.assertSqlAccepted}.
   */
  knownToAcceptSql(): boolean {
    return this.acceptsSql && !this.lifetime.signal.aborted
  }

  private async read(refresh = false): Promise<CapabilityReport> {
    if (this.lifetime.signal.aborted) throw new RemoteError('TRANSPORT_ERROR', 'Transport is closed')
    if (refresh) this.pending = null
    if (this.pending === null) {
      const request = this.fetch()
      this.pending = request
      this.acceptsSql = false
      request.then(
        report => {
          if (this.pending === request) this.acceptsSql = report.capabilities.includes(SQL_QUERY_CAPABILITY)
        },
        err => {
          if (this.pending !== request) return
          if (isMissingEndpoint(err)) this.acceptsSql = true
          else this.pending = null
        },
      )
    }
    return this.pending
  }

  async registryDigest(refresh = false): Promise<string | undefined> {
    try {
      return (await this.read(refresh)).registryDigest
    } catch (err) {
      if (isMissingEndpoint(err)) return undefined
      throw err
    }
  }

  async assertSqlAccepted(): Promise<void> {
    let report: CapabilityReport
    try {
      report = await this.read()
    } catch (err) {
      if (isMissingEndpoint(err)) return
      throw err
    }

    if (!report.capabilities.includes(SQL_QUERY_CAPABILITY)) {
      throw new RemoteError('SQL_NOT_ACCEPTED', SQL_REFUSED_MESSAGE)
    }
  }

  private async fetch(): Promise<CapabilityReport> {
    const url = await this.resolveUrl()
    return fetchCapabilityReport({
      url,
      headers: this.identity.headers,
      credentials: this.identity.credentials,
      requestTimeoutMs: this.requestTimeoutMs,
      cancel: this.lifetime.signal,
    })
  }
}

function isMissingEndpoint(err: unknown): boolean {
  return err instanceof RemoteError && err.code === 'NOT_FOUND'
}

export class TransportLifetime {
  private readonly controller = new AbortController()

  get closed(): boolean {
    return this.controller.signal.aborted
  }

  close(): void {
    this.controller.abort()
  }

  assertOpen(): void {
    if (this.closed) throw new RemoteError('TRANSPORT_ERROR', 'Transport is closed')
  }

  async wait<T>(work: () => Promise<T>): Promise<T> {
    this.assertOpen()
    const signal = this.controller.signal
    let cancel = () => {}
    try {
      return await new Promise<T>((resolve, reject) => {
        cancel = () => reject(new RemoteError('TRANSPORT_ERROR', 'Transport is closed'))
        signal.addEventListener('abort', cancel, { once: true })
        work().then(resolve, reject)
      })
    } finally {
      signal.removeEventListener('abort', cancel)
    }
  }
}

export class EndpointCapabilities {
  private readonly servers = new Map<string, { server: ServerCapabilities; readers: number }>()

  constructor(private readonly create: (url: string) => ServerCapabilities) {}

  async read<T>(
    url: string,
    lifetime: TransportLifetime,
    read: (server: ServerCapabilities) => Promise<T>,
  ): Promise<T> {
    lifetime.assertOpen()
    let entry = this.servers.get(url)
    if (!entry) {
      entry = { server: this.create(url), readers: 0 }
      this.servers.set(url, entry)
    }
    entry.readers++
    try {
      return await lifetime.wait(() => read(entry.server))
    } finally {
      entry.readers--
      if (lifetime.closed && entry.readers === 0) {
        this.servers.delete(url)
        entry.server.close()
      }
    }
  }

  acceptsSql(url: string): boolean {
    return this.servers.get(url)?.server.knownToAcceptSql() === true
  }
}
