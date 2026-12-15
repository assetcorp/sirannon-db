import { decodeBoundParams, validateWriteConcern } from './protocol.js'
import type { WSOperationContext } from './ws-operations.js'
import { isValidParams } from './ws-operations.js'
import type { SocketTransactions } from './ws-transactions.js'

/**
 * The message types that open, use, and end an interactive transaction on a WebSocket.
 *
 * @internal
 */
export type TransactionControlType = 'begin' | 'statement' | 'commit' | 'rollback'

async function handleBegin(
  ctx: WSOperationContext,
  transactions: SocketTransactions,
  msg: Record<string, unknown>,
  id: string,
): Promise<void> {
  const writeConcern = validateWriteConcern(msg.writeConcern)
  if (!writeConcern.ok) {
    ctx.sendError(id, 'INVALID_MESSAGE', writeConcern.message)
    return
  }
  try {
    await transactions.begin(ctx.target, writeConcern.value ? { writeConcern: writeConcern.value } : undefined)
    ctx.sendResult(id, { begun: true })
  } catch (err) {
    ctx.sendCaughtError(id, err)
  }
}

async function handleStatement(
  ctx: WSOperationContext,
  transactions: SocketTransactions,
  msg: Record<string, unknown>,
  id: string,
): Promise<void> {
  if (typeof msg.sql !== 'string' || msg.sql.length === 0) {
    ctx.sendError(id, 'INVALID_MESSAGE', 'Statement message requires a non-empty "sql" string field')
    return
  }
  if (!isValidParams(msg.params)) {
    ctx.sendError(id, 'INVALID_MESSAGE', '"params" must be an object or array')
    return
  }
  const params = decodeBoundParams(msg.params, 'params')
  if (!params.ok) {
    ctx.sendError(id, 'INVALID_MESSAGE', params.message)
    return
  }
  try {
    ctx.sendResult(id, await transactions.statement(msg.sql, params.value))
  } catch (err) {
    ctx.sendCaughtError(id, err)
  }
}

async function handleEnd(
  ctx: WSOperationContext,
  transactions: SocketTransactions,
  commit: boolean,
  id: string,
): Promise<void> {
  try {
    if (commit) await transactions.commit()
    else await transactions.rollback()
    ctx.sendResult(id, { committed: commit })
  } catch (err) {
    ctx.sendCaughtError(id, err)
  }
}

/**
 * Handles one message that opens, uses, or ends the socket's interactive transaction, and replies to it.
 *
 * @param ctx - The socket's execution target and the functions that reply on the socket.
 * @param transactions - The socket's interactive transaction.
 * @param msg - The parsed message.
 * @param type - The message's type.
 * @param id - The message's request id, which the reply carries.
 * @returns A promise that settles once the server has replied.
 * @internal
 */
export function handleTransactionControlMessage(
  ctx: WSOperationContext,
  transactions: SocketTransactions,
  msg: Record<string, unknown>,
  type: TransactionControlType,
  id: string,
): Promise<void> {
  switch (type) {
    case 'begin':
      return handleBegin(ctx, transactions, msg, id)
    case 'statement':
      return handleStatement(ctx, transactions, msg, id)
    case 'commit':
      return handleEnd(ctx, transactions, true, id)
    case 'rollback':
      return handleEnd(ctx, transactions, false, id)
  }
}
