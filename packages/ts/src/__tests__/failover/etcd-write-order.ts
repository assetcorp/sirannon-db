import { InterceptingCall, type Interceptor, status } from '@grpc/grpc-js'
import type { ITxnRequest, ITxnResponse, IWatchResponse } from 'etcd3'

export class EtcdWriteOrder {
  private held?: { previousLease?: string }
  private deliver: (() => void) | undefined
  private observed = false

  constructor(private readonly key: string) {}

  hold(previousLease?: string): void {
    this.held = { previousLease }
    this.observed = false
  }

  get watchPrecedesReply(): boolean {
    return this.observed && this.deliver !== undefined
  }

  release(): void {
    this.held = undefined
    this.deliver?.()
    this.deliver = undefined
  }

  readonly intercept: Interceptor = (options, nextCall) => {
    const call = nextCall(options)
    if (options.method_definition.path.endsWith('/Watch')) {
      return new InterceptingCall(call, {
        start: (metadata, _listener, next) => {
          next(metadata, {
            onReceiveMessage: (response: IWatchResponse, forward) => {
              const held = this.held
              const changed =
                held &&
                response.events.some(
                  event =>
                    event.type === 'Put' &&
                    event.kv.key.toString() === this.key &&
                    event.kv.lease !== held.previousLease,
                )
              forward(response)
              if (changed)
                setImmediate(() => {
                  if (this.held === held) this.observed = true
                })
            },
          })
        },
      })
    }
    if (!options.method_definition.path.endsWith('/Txn')) return new InterceptingCall(call)
    let writing = false
    return new InterceptingCall(call, {
      sendMessage: (request: ITxnRequest, forward) => {
        writing = !!this.held && request.success?.some(op => op.request_put?.key?.toString() === this.key) === true
        forward(request)
      },
      start: (metadata, _listener, next) => {
        next(metadata, {
          onReceiveMessage: (response: ITxnResponse, forward) => {
            writing = writing && response.succeeded
            forward(response)
          },
          onReceiveStatus: (result, forward) => {
            if (writing && this.held && !this.deliver && result.code === status.OK) {
              this.deliver = () => forward(result)
            } else forward(result)
          },
        })
      },
    })
  }
}
