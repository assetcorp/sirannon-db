import { randomUUID } from 'node:crypto'
import { SirannonError } from '../../core/errors.js'
import { executionTimeoutOf } from '../../core/execution-deadline.js'
import type { Transaction } from '../../core/transaction.js'
import type { ExecuteResult, Params, QueryOptions } from '../../core/types.js'
import { SyncError, TopologyError } from '../errors.js'
import { withReplicationLease } from '../node/pooled-writer.js'
import type { ForwardedTransactionResult } from '../types.js'
import {
  assertReadConcern,
  canAcceptLocalWrite,
  getCoordinatorMessageFields,
  getForwardingPrimaryPeerId,
  throwNotCurrentPrimary,
} from './coordinator-authority.js'
import type { ReplicationEngine } from './engine.js'
import { isLocalNodeRemoved } from './local-membership.js'
import { replicatedSchemaChangeOf } from './schema-statement.js'
import { activeTransaction, joinTransaction } from './transaction-context.js'

/**
 * Throws when this node is outside its replication group, or has yet to finish its first sync.
 *
 * @param engine - The replication engine of this node.
 * @param activity - What the node was asked to do, which the error message names.
 * @throws A `TopologyError` for a node outside the group, and a `SyncError` before the first sync finishes.
 * @internal
 */
export function assertReadyPhase(engine: ReplicationEngine, activity: 'serve reads' | 'accept operations'): void {
  assertGroupMember(engine)
  if (engine.host && !engine.coordinatorState) throw new SyncError('This group is waiting for its primary to create it')
  if (engine.syncState.phase !== 'ready') {
    throw new SyncError(`Node is in '${engine.syncState.phase}' phase and cannot ${activity}`)
  }
}

function assertGroupMember(engine: ReplicationEngine): void {
  if (!isLocalNodeRemoved(engine)) return
  throw new TopologyError(
    `Node '${engine.nodeId}' is not a member of replication group '${engine.config.coordinator?.groupId}', so it serves no reads or writes`,
  )
}

function fromForwarded(result: ForwardedTransactionResult['results'][number]): ExecuteResult {
  return {
    changes: result.changes,
    lastInsertRowId:
      typeof result.lastInsertRowId === 'string' ? BigInt(result.lastInsertRowId) : result.lastInsertRowId,
  }
}

export async function query<T>(
  engine: ReplicationEngine,
  sql: string,
  params?: Params,
  options?: QueryOptions,
): Promise<T[]> {
  const held = activeTransaction(engine)
  if (held)
    return options?.executionTimeoutMs === undefined
      ? held.tx.query<T>(sql, params)
      : joinTransaction(held, tx => tx.query<T>(sql, params), options)
  if (!engine.usesDatabaseWriter || !engine.running) {
    assertReadyPhase(engine, 'serve reads')
    await assertReadConcern(engine, options?.readConcern?.level)
  }
  return engine.database.query<T>(sql, params, options)
}

export async function execute(
  engine: ReplicationEngine,
  sql: string,
  params?: Params,
  options?: QueryOptions,
): Promise<ExecuteResult> {
  const held = activeTransaction(engine)
  if (held) return joinTransaction(held, tx => tx.execute(sql, params), options)
  assertReadyPhase(engine, 'accept operations')

  if (!(await canAcceptLocalWrite(engine))) {
    if (engine.config.writeForwarding) {
      const result = await forwardStatements(engine, [{ sql, params }], options)
      const first = result.results[0]
      return first ? fromForwarded(first) : { changes: 0, lastInsertRowId: 0 }
    }
    throwNotCurrentPrimary(engine)
  }

  return engine.localExecutor.executeLocally(sql, params, options)
}

export async function executeBatch(
  engine: ReplicationEngine,
  sql: string,
  paramsBatch: Params[],
  options?: QueryOptions,
): Promise<ExecuteResult[]> {
  const held = activeTransaction(engine)
  if (held) return joinTransaction(held, tx => tx.executeBatch(sql, paramsBatch), options)
  assertReadyPhase(engine, 'accept operations')

  if (!(await canAcceptLocalWrite(engine))) {
    if (engine.config.writeForwarding) {
      const statements = paramsBatch.map(p => ({ sql, params: p }))
      const result = await forwardStatements(engine, statements, options)
      return result.results.map(fromForwarded)
    }
    throwNotCurrentPrimary(engine)
  }

  return engine.localExecutor.executeBatchLocally(sql, paramsBatch, options)
}

export async function executeTransaction(
  engine: ReplicationEngine,
  statements: readonly { sql: string; params?: Params }[],
  options?: QueryOptions,
): Promise<ExecuteResult[]> {
  assertReadyPhase(engine, 'accept operations')
  const held = activeTransaction(engine)
  if (held)
    return joinTransaction(
      held,
      async tx => {
        const results: ExecuteResult[] = []
        for (const stmt of statements) results.push(await tx.execute(stmt.sql, stmt.params))
        return results
      },
      options,
    )
  const owned = statements.map(statement => ({ sql: statement.sql, params: statement.params }))
  if (owned.length === 0) {
    if (executionTimeoutOf(options, true) !== undefined) {
      await withReplicationLease(engine.writerConn, async conn => {
        executionTimeoutOf(options, !!(await conn.prepare('SELECT 1')).withTimeLimit)
      })
    }
    return []
  }

  if (!(await canAcceptLocalWrite(engine))) {
    if (engine.config.writeForwarding) {
      const result = await forwardStatements(engine, owned, options)
      return result.results.map(fromForwarded)
    }
    throwNotCurrentPrimary(engine)
  }

  return engine.localExecutor.executeStatementsLocally(owned, options)
}

export async function transaction<T>(
  engine: ReplicationEngine,
  fn: (tx: Transaction) => Promise<T>,
  options?: QueryOptions,
): Promise<T> {
  const held = activeTransaction(engine)
  if (held) return joinTransaction(held, fn, options)
  assertReadyPhase(engine, 'accept operations')
  if (!(await canAcceptLocalWrite(engine))) {
    throw new TopologyError('This node cannot accept writes in transaction mode')
  }
  return engine.localExecutor.executeTransactionLocally(fn, options)
}

export async function forwardStatements(
  engine: ReplicationEngine,
  statements: Array<{ sql: string; params?: Params }>,
  options?: QueryOptions,
): Promise<ForwardedTransactionResult> {
  assertGroupMember(engine)
  const writeConcern = options?.writeConcern
  if (await canAcceptLocalWrite(engine)) {
    return engine.localExecutor.executeForwardedLocally(statements, writeConcern, options?.executionTimeoutMs)
  }

  if (engine.host && statements.some(statement => replicatedSchemaChangeOf(statement.sql)))
    throwNotCurrentPrimary(engine)
  if (executionTimeoutOf(options, true) !== undefined)
    throw new SirannonError(
      'Forwarded writes with an execution time limit must execute on the primary',
      'EXECUTION_TIMEOUT_UNSUPPORTED',
    )
  const primaryPeerId = getForwardingPrimaryPeerId(engine)

  if (primaryPeerId === null) {
    throw new TopologyError('No primary node available for write forwarding')
  }

  return engine.config.transport.forward(primaryPeerId, {
    statements,
    requestId: randomUUID(),
    ...getCoordinatorMessageFields(engine),
    ...(writeConcern === undefined ? {} : { writeConcern }),
  })
}
