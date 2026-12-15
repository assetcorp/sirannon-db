import type { Database } from '../core/database.js'
import type { ServerExecutionTarget, Subscription } from '../core/types.js'
import type { DeviceChangeStream } from './ws-device-stream.js'
import type { WSOperationContext } from './ws-operations.js'
import type { InFlightRequests } from './ws-shutdown.js'
import type { SocketTransactions } from './ws-transactions.js'

/**
 * Holds what the WebSocket handler keeps for one open connection: its database, its subscriptions and device streams,
 * its requests in progress, and the context that its statements reply through.
 *
 * @internal
 */
export interface ConnectionState {
  databaseId: string
  database: Database
  executionTarget: ServerExecutionTarget
  identity: unknown
  subscriptions: Map<string, Subscription>
  deviceStreams: Map<string, DeviceChangeStream>
  requests: InFlightRequests
  transactions: SocketTransactions
  overloaded: boolean
  operationContext?: WSOperationContext
}

/**
 * Stops all subscriptions for one socket.
 * @param state - The socket whose subscriptions should end.
 * @returns Nothing.
 * @internal
 */
export function stopSubscriptions(state: ConnectionState): void {
  for (const sub of state.subscriptions.values()) sub.unsubscribe()
  state.subscriptions.clear()
}
