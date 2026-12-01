import { InterceptingCall, type Interceptor, status } from '@grpc/grpc-js'
import type { ITxnRequest, IWatchResponse } from 'etcd3'

export class SessionRegistrationOrder {
  private previousLease: string | undefined
  private deliver: (() => void) | undefined
  private observed = false

  constructor(private readonly sessionKey: string) {}

  hold(previousLease: string): void {
    this.previousLease = previousLease
    this.observed = false
  }

  get watchPrecedesReply(): boolean {
    return this.observed && this.deliver !== undefined
  }

  release(): void {
    this.previousLease = undefined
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
              const lease = this.previousLease
              const replaced =
                lease !== undefined &&
                response.events.some(
                  event =>
                    event.type === 'Put' && event.kv.key.toString() === this.sessionKey && event.kv.lease !== lease,
                )
              forward(response)
              if (replaced)
                setImmediate(() => {
                  if (this.previousLease === lease) this.observed = true
                })
            },
          })
        },
      })
    }
    if (!options.method_definition.path.endsWith('/Txn')) return new InterceptingCall(call)
    let registration = false
    return new InterceptingCall(call, {
      sendMessage: (request: ITxnRequest, forward) => {
        registration = request.success?.some(op => op.request_put?.key?.toString() === this.sessionKey) === true
        forward(request)
      },
      start: (metadata, _listener, next) => {
        next(metadata, {
          onReceiveStatus: (result, forward) => {
            if (registration && this.previousLease !== undefined && result.code === status.OK) {
              this.deliver = () => forward(result)
            } else forward(result)
          },
        })
      },
    })
  }
}
