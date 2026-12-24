import { InterceptingCall, type Interceptor } from '@grpc/grpc-js'
import type { ITxnRequest } from 'etcd3'
import { GroupReadHold } from './group-read-hold.js'

export class AuthorityReadHold extends GroupReadHold {
  constructor(
    private readonly clusterKey: string,
    private readonly groupId: string,
  ) {
    super()
  }

  private matches(request: ITxnRequest): boolean {
    const keys = request.success?.map(op => op.request_range?.key?.toString()) ?? []
    return keys.includes(`${this.clusterKey}/nodes/`) && keys.includes(`${this.clusterKey}/groups/${this.groupId}`)
  }

  readonly intercept: Interceptor = (options, nextCall) => {
    const call = nextCall(options)
    if (!options.method_definition.path.endsWith('/Txn')) return new InterceptingCall(call)
    let held = false
    return new InterceptingCall(call, {
      sendMessage: (request: ITxnRequest, forward) => {
        held = this.matches(request)
        forward(request)
      },
      start: (metadata, _listener, next) => {
        next(metadata, {
          onReceiveStatus: (result, forward) => {
            if (held) void this.pass().then(() => forward(result))
            else forward(result)
          },
        })
      },
    })
  }
}
