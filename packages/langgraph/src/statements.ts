import type { BoundStatement } from './sql-target.js'

export const CHECKPOINTS_TABLE = 'langgraph_checkpoints'
export const WRITES_TABLE = 'langgraph_writes'

export const SCHEMA_STATEMENTS: readonly BoundStatement[] = [
  {
    sql: `CREATE TABLE IF NOT EXISTS ${CHECKPOINTS_TABLE} (
  thread_id TEXT NOT NULL,
  checkpoint_ns TEXT NOT NULL DEFAULT '',
  checkpoint_id TEXT NOT NULL,
  parent_checkpoint_id TEXT,
  type TEXT,
  checkpoint BLOB,
  metadata BLOB,
  PRIMARY KEY (thread_id, checkpoint_ns, checkpoint_id)
)`,
    params: [],
  },
  {
    sql: `CREATE TABLE IF NOT EXISTS ${WRITES_TABLE} (
  thread_id TEXT NOT NULL,
  checkpoint_ns TEXT NOT NULL DEFAULT '',
  checkpoint_id TEXT NOT NULL,
  task_id TEXT NOT NULL,
  task_path TEXT NOT NULL DEFAULT '',
  idx INTEGER NOT NULL,
  channel TEXT NOT NULL,
  type TEXT,
  value BLOB,
  PRIMARY KEY (thread_id, checkpoint_ns, checkpoint_id, task_id, idx)
)`,
    params: [],
  },
]

const CHECKPOINT_COLUMNS = 'thread_id, checkpoint_ns, checkpoint_id, parent_checkpoint_id, type, checkpoint, metadata'

export interface CheckpointRow {
  thread_id: string
  checkpoint_ns: string
  checkpoint_id: string
  parent_checkpoint_id: string | null
  type: string | null
  checkpoint: unknown
  metadata: unknown
}

export interface WriteRow {
  thread_id: string
  checkpoint_ns: string
  checkpoint_id: string
  task_id: string
  task_path: string
  idx: number
  channel: string
  type: string | null
  value: unknown
}

export function selectLatestCheckpoint(threadId: string, namespace: string): BoundStatement {
  return {
    sql: `SELECT ${CHECKPOINT_COLUMNS} FROM ${CHECKPOINTS_TABLE}
WHERE thread_id = ? AND checkpoint_ns = ? ORDER BY checkpoint_id DESC LIMIT 1`,
    params: [threadId, namespace],
  }
}

export function selectCheckpoint(threadId: string, namespace: string, checkpointId: string): BoundStatement {
  return {
    sql: `SELECT ${CHECKPOINT_COLUMNS} FROM ${CHECKPOINTS_TABLE}
WHERE thread_id = ? AND checkpoint_ns = ? AND checkpoint_id = ?`,
    params: [threadId, namespace, checkpointId],
  }
}

export interface CheckpointListQuery {
  threadId: string | undefined
  namespace: string | undefined
  checkpointId: string | undefined
  before: string | undefined
  after: readonly [checkpointId: string, threadId: string, namespace: string] | undefined
  pageSize: number
}

export function selectCheckpointPage(query: CheckpointListQuery): BoundStatement {
  const conditions: string[] = []
  const params: unknown[] = []
  if (query.threadId !== undefined) {
    conditions.push('thread_id = ?')
    params.push(query.threadId)
  }
  if (query.namespace !== undefined) {
    conditions.push('checkpoint_ns = ?')
    params.push(query.namespace)
  }
  if (query.checkpointId !== undefined) {
    conditions.push('checkpoint_id = ?')
    params.push(query.checkpointId)
  }
  if (query.before !== undefined) {
    conditions.push('checkpoint_id < ?')
    params.push(query.before)
  }
  if (query.after !== undefined) {
    conditions.push('(checkpoint_id, thread_id, checkpoint_ns) < (?, ?, ?)')
    params.push(...query.after)
  }
  const where = conditions.length === 0 ? '' : `WHERE ${conditions.join(' AND ')}`
  params.push(query.pageSize)
  return {
    sql: `SELECT ${CHECKPOINT_COLUMNS} FROM ${CHECKPOINTS_TABLE} ${where}
ORDER BY checkpoint_id DESC, thread_id DESC, checkpoint_ns DESC LIMIT ?`,
    params,
  }
}

export function selectWritesOf(checkpoints: readonly CheckpointRow[]): BoundStatement {
  const tuples = checkpoints.map(() => '(?, ?, ?)').join(', ')
  return {
    sql: `SELECT thread_id, checkpoint_ns, checkpoint_id, task_id, task_path, idx, channel, type, value
FROM ${WRITES_TABLE} WHERE (thread_id, checkpoint_ns, checkpoint_id) IN (VALUES ${tuples})`,
    params: checkpoints.flatMap(row => [row.thread_id, row.checkpoint_ns, row.checkpoint_id]),
  }
}

export function selectPendingSends(
  threadId: string,
  namespace: string,
  parentCheckpointId: string,
  tasksChannel: string,
): BoundStatement {
  return {
    sql: `SELECT type, value FROM ${WRITES_TABLE}
WHERE thread_id = ? AND checkpoint_ns = ? AND checkpoint_id = ? AND channel = ? ORDER BY idx`,
    params: [threadId, namespace, parentCheckpointId, tasksChannel],
  }
}

export function upsertCheckpoint(row: CheckpointRow): BoundStatement {
  return {
    sql: `INSERT OR REPLACE INTO ${CHECKPOINTS_TABLE} (${CHECKPOINT_COLUMNS}) VALUES (?, ?, ?, ?, ?, ?, ?)`,
    params: [
      row.thread_id,
      row.checkpoint_ns,
      row.checkpoint_id,
      row.parent_checkpoint_id,
      row.type,
      row.checkpoint,
      row.metadata,
    ],
  }
}

export function insertWrite(row: WriteRow, replaceExisting: boolean): BoundStatement {
  const conflict = replaceExisting ? 'OR REPLACE' : 'OR IGNORE'
  return {
    sql: `INSERT ${conflict} INTO ${WRITES_TABLE}
(thread_id, checkpoint_ns, checkpoint_id, task_id, task_path, idx, channel, type, value)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
    params: [
      row.thread_id,
      row.checkpoint_ns,
      row.checkpoint_id,
      row.task_id,
      row.task_path,
      row.idx,
      row.channel,
      row.type,
      row.value,
    ],
  }
}

export function deleteThreadStatements(threadId: string): BoundStatement[] {
  return [
    { sql: `DELETE FROM ${CHECKPOINTS_TABLE} WHERE thread_id = ?`, params: [threadId] },
    { sql: `DELETE FROM ${WRITES_TABLE} WHERE thread_id = ?`, params: [threadId] },
  ]
}
