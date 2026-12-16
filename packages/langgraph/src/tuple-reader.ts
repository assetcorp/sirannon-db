import type { RunnableConfig } from '@langchain/core/runnables'
import {
  type Checkpoint,
  type CheckpointMetadata,
  type CheckpointPendingWrite,
  type CheckpointTuple,
  compareWritesSortKeys,
  maxChannelVersion,
  type SerializerProtocol,
  TASKS,
  writesSortKey,
} from '@langchain/langgraph-checkpoint'
import type { SqlTarget } from './sql-target.js'
import { type CheckpointRow, selectPendingSends, selectWritesOf, type WriteRow } from './statements.js'

const CHECKPOINT_FORMAT_WITH_SENDS_IN_WRITES = 4
const DEFAULT_SERIALIZED_TYPE = 'json'

export interface LoadedCheckpointRow {
  readonly row: CheckpointRow
  readonly metadata: CheckpointMetadata
}

function describe(row: Pick<CheckpointRow, 'thread_id' | 'checkpoint_ns' | 'checkpoint_id'>): string {
  return `checkpoint '${row.checkpoint_id}' of thread '${row.thread_id}' in namespace '${row.checkpoint_ns}'`
}

function rowKey(row: Pick<CheckpointRow, 'thread_id' | 'checkpoint_ns' | 'checkpoint_id'>): string {
  return JSON.stringify([row.thread_id, row.checkpoint_ns, row.checkpoint_id])
}

function sortedWrites(rows: WriteRow[]): WriteRow[] {
  return rows
    .map(row => ({ row, key: writesSortKey(row.task_path ?? '', row.task_id, Number(row.idx)) }))
    .sort((a, b) => compareWritesSortKeys(a.key, b.key))
    .map(entry => entry.row)
}

export class TupleReader {
  constructor(
    private readonly target: SqlTarget,
    private readonly serde: () => SerializerProtocol,
    private readonly firstVersion: () => string | number,
  ) {}

  async load(type: string | null, value: unknown, what: string): Promise<unknown> {
    if (!(value instanceof Uint8Array) && typeof value !== 'string') {
      throw new Error(`The ${what} holds no serialized value`)
    }
    try {
      return await this.serde().loadsTyped(type ?? DEFAULT_SERIALIZED_TYPE, value)
    } catch (err) {
      throw new Error(`The ${what} holds a value that the serializer cannot read`, { cause: err })
    }
  }

  async withMetadata(row: CheckpointRow): Promise<LoadedCheckpointRow> {
    const metadata = await this.load(row.type, row.metadata, `metadata of ${describe(row)}`)
    if (metadata === null || typeof metadata !== 'object') {
      throw new Error(`The metadata of ${describe(row)} is not an object`)
    }
    return { row, metadata: metadata as CheckpointMetadata }
  }

  async tuples(loaded: readonly LoadedCheckpointRow[], requested?: RunnableConfig): Promise<CheckpointTuple[]> {
    if (loaded.length === 0) return []
    const writeRows = await this.target.read<WriteRow>(...spread(selectWritesOf(loaded.map(entry => entry.row))))
    const writesByCheckpoint = new Map<string, WriteRow[]>()
    for (const write of writeRows) {
      const key = rowKey(write)
      const group = writesByCheckpoint.get(key)
      if (group === undefined) writesByCheckpoint.set(key, [write])
      else group.push(write)
    }
    return Promise.all(
      loaded.map(entry => this.tuple(entry, writesByCheckpoint.get(rowKey(entry.row)) ?? [], requested)),
    )
  }

  private async tuple(
    { row, metadata }: LoadedCheckpointRow,
    writes: WriteRow[],
    requested: RunnableConfig | undefined,
  ): Promise<CheckpointTuple> {
    const checkpoint = await this.checkpointOf(row)
    const pendingWrites = await Promise.all(
      sortedWrites(writes).map(
        async (write): Promise<CheckpointPendingWrite> => [
          write.task_id,
          write.channel,
          await this.load(write.type, write.value, `write ${write.idx} of task '${write.task_id}' on ${describe(row)}`),
        ],
      ),
    )
    const address = { thread_id: row.thread_id, checkpoint_ns: row.checkpoint_ns }
    const tuple: CheckpointTuple = {
      config: requested ?? { configurable: { ...address, checkpoint_id: row.checkpoint_id } },
      checkpoint,
      metadata,
      pendingWrites,
    }
    if (row.parent_checkpoint_id !== null) {
      tuple.parentConfig = { configurable: { ...address, checkpoint_id: row.parent_checkpoint_id } }
    }
    return tuple
  }

  private async checkpointOf(row: CheckpointRow): Promise<Checkpoint> {
    const loaded = await this.load(row.type, row.checkpoint, describe(row))
    if (loaded === null || typeof loaded !== 'object' || typeof (loaded as Checkpoint).v !== 'number') {
      throw new Error(`The ${describe(row)} is not a checkpoint`)
    }
    const checkpoint = loaded as Checkpoint
    checkpoint.channel_values ??= {}
    checkpoint.channel_versions ??= {}
    checkpoint.versions_seen ??= {}
    if (checkpoint.v < CHECKPOINT_FORMAT_WITH_SENDS_IN_WRITES && row.parent_checkpoint_id !== null) {
      await this.migratePendingSends(checkpoint, row, row.parent_checkpoint_id)
    }
    return checkpoint
  }

  private async migratePendingSends(checkpoint: Checkpoint, row: CheckpointRow, parentId: string): Promise<void> {
    const sends = await this.target.read<Pick<WriteRow, 'type' | 'value'>>(
      ...spread(selectPendingSends(row.thread_id, row.checkpoint_ns, parentId, TASKS)),
    )
    checkpoint.channel_values[TASKS] = await Promise.all(
      sends.map(send => this.load(send.type, send.value, `pending send of ${describe(row)}`)),
    )
    const versions = Object.values(checkpoint.channel_versions)
    checkpoint.channel_versions[TASKS] = versions.length > 0 ? maxChannelVersion(...versions) : this.firstVersion()
  }
}

function spread(statement: { sql: string; params: unknown[] }): [string, unknown[]] {
  return [statement.sql, statement.params]
}
