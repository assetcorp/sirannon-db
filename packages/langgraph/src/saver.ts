import type { RunnableConfig } from '@langchain/core/runnables'
import {
  BaseCheckpointSaver,
  type ChannelVersions,
  type Checkpoint,
  type CheckpointListOptions,
  type CheckpointMetadata,
  type CheckpointTuple,
  copyCheckpoint,
  type PendingWrite,
  type SerializerProtocol,
  WRITES_IDX_MAP,
} from '@langchain/langgraph-checkpoint'
import {
  definedFilter,
  listLimit,
  matchesFilter,
  optionalCheckpointId,
  optionalKey,
  requiredKey,
} from './configurable.js'
import { type SirannonDatabase, type SqlTarget, sqlTarget } from './sql-target.js'
import {
  type CheckpointListQuery,
  type CheckpointRow,
  deleteThreadStatements,
  insertWrite,
  SCHEMA_STATEMENTS,
  selectCheckpoint,
  selectCheckpointPage,
  selectLatestCheckpoint,
  upsertCheckpoint,
} from './statements.js'
import { TupleReader } from './tuple-reader.js'

const LIST_PAGE_SIZE = 100

/**
 * A LangGraph.js checkpoint saver that keeps every thread's checkpoints and pending writes in a Sirannon database.
 *
 * Pass it to `graph.compile({ checkpointer })`. The saver creates the `langgraph_checkpoints` and `langgraph_writes`
 * tables on first use, so the database needs no migration. It works the same way with a database embedded in this
 * process and with a database on a Sirannon server, which has to accept SQL. Each call to
 * {@link SirannonSaver.putWrites} and {@link SirannonSaver.deleteThread} commits in one transaction, so a failure
 * leaves none of its rows behind.
 *
 * @public
 */
export class SirannonSaver extends BaseCheckpointSaver {
  private readonly target: SqlTarget
  private readonly reader: TupleReader
  private ready: Promise<void> | undefined

  /**
   * Returns a saver that keeps its checkpoints in `database`.
   *
   * @param database - The embedded database, or the client's handle to a database on a Sirannon server.
   * @param serde - The serializer for checkpoints, metadata, and writes, which defaults to LangGraph's JSON serializer.
   * @throws A `TypeError` when `database` is an embedded in-memory database.
   */
  constructor(database: SirannonDatabase, serde?: SerializerProtocol) {
    super(serde)
    this.target = sqlTarget(database)
    this.reader = new TupleReader(
      this.target,
      () => this.serde,
      () => this.getNextVersion(undefined),
    )
  }

  /**
   * Creates the saver's two tables when they are missing, and does nothing once they exist.
   *
   * Every other method calls it first, so call it yourself only to create the tables ahead of the first graph run.
   *
   * @returns A promise that settles once both tables exist.
   */
  setup(): Promise<void> {
    this.ready ??= this.target.write(SCHEMA_STATEMENTS).catch((err: unknown) => {
      this.ready = undefined
      throw err
    })
    return this.ready
  }

  /**
   * Returns one checkpoint of a thread with its pending writes: the one that `configurable.checkpoint_id` names, or the
   * latest checkpoint of the thread when the config holds no `checkpoint_id` or an empty one.
   *
   * @param config - The config whose `configurable` holds `thread_id`, and optionally `checkpoint_ns` and
   * `checkpoint_id`.
   * @returns The checkpoint tuple, or `undefined` when the thread has no such checkpoint.
   */
  async getTuple(config: RunnableConfig): Promise<CheckpointTuple | undefined> {
    await this.setup()
    const threadId = requiredKey(config, 'thread_id', 'read a checkpoint')
    const namespace = optionalKey(config, 'checkpoint_ns') ?? ''
    const checkpointId = optionalCheckpointId(config)
    const statement =
      checkpointId === undefined
        ? selectLatestCheckpoint(threadId, namespace)
        : selectCheckpoint(threadId, namespace, checkpointId)
    const [row] = await this.target.read<CheckpointRow>(statement.sql, statement.params)
    if (row === undefined) return undefined
    const [tuple] = await this.reader.tuples(
      [await this.reader.withMetadata(row)],
      checkpointId === undefined ? undefined : config,
    )
    return tuple
  }

  /**
   * Yields checkpoints with their pending writes, newest first.
   *
   * The saver reads checkpoints in pages of 100, so a caller that stops early reads no further pages.
   *
   * @param config - The config whose `configurable` narrows the list to one `thread_id`, one `checkpoint_ns`, or one
   * `checkpoint_id`. Leave a key out to list across every value of it. An empty `checkpoint_id` counts as absent.
   * @param options - `limit` caps the number of checkpoints, `before` yields only checkpoints older than the one that it
   * names, and `filter` yields only checkpoints whose metadata holds each listed key with an equal value.
   * @returns The checkpoint tuples, newest first.
   */
  async *list(config: RunnableConfig, options?: CheckpointListOptions): AsyncGenerator<CheckpointTuple> {
    await this.setup()
    let remaining = listLimit(options?.limit)
    if (remaining === 0) return
    const filter = definedFilter(options?.filter)
    const query: CheckpointListQuery = {
      threadId: optionalKey(config, 'thread_id'),
      namespace: optionalKey(config, 'checkpoint_ns'),
      checkpointId: optionalCheckpointId(config),
      before: optionalCheckpointId(options?.before),
      after: undefined,
      pageSize: filter.length === 0 && remaining !== undefined ? Math.min(remaining, LIST_PAGE_SIZE) : LIST_PAGE_SIZE,
    }
    for (;;) {
      const statement = selectCheckpointPage(query)
      const page = await this.target.read<CheckpointRow>(statement.sql, statement.params)
      const last = page.at(-1)
      if (last === undefined) return
      query.after = [last.checkpoint_id, last.thread_id, last.checkpoint_ns]
      const loaded = await Promise.all(page.map(row => this.reader.withMetadata(row)))
      const matching = loaded.filter(entry => matchesFilter(entry.metadata, filter))
      const wanted = remaining === undefined ? matching : matching.slice(0, remaining)
      for (const tuple of await this.reader.tuples(wanted)) {
        yield tuple
        if (remaining !== undefined) {
          remaining -= 1
          if (remaining === 0) return
        }
      }
      if (page.length < query.pageSize) return
    }
  }

  /**
   * Saves a checkpoint and its metadata, replacing a checkpoint with the same identifier.
   *
   * @param config - The config whose `configurable` holds `thread_id`, and `checkpoint_id` naming the parent
   * checkpoint when there is one.
   * @param checkpoint - The checkpoint to save.
   * @param metadata - The checkpoint's metadata.
   * @param _newVersions - The channel versions that changed, which this saver keeps inside the checkpoint itself.
   * @returns The config that names the saved checkpoint.
   */
  async put(
    config: RunnableConfig,
    checkpoint: Checkpoint,
    metadata: CheckpointMetadata,
    _newVersions: ChannelVersions,
  ): Promise<RunnableConfig> {
    await this.setup()
    const threadId = requiredKey(config, 'thread_id', 'save a checkpoint')
    const namespace = optionalKey(config, 'checkpoint_ns') ?? ''
    const parentId = optionalCheckpointId(config)
    if (typeof checkpoint?.id !== 'string' || checkpoint.id === '') {
      throw new TypeError('Failed to save a checkpoint: the checkpoint has no string "id"')
    }
    const [[checkpointType, serializedCheckpoint], [metadataType, serializedMetadata]] = await Promise.all([
      this.serde.dumpsTyped(copyCheckpoint(checkpoint)),
      this.serde.dumpsTyped(metadata),
    ])
    if (checkpointType !== metadataType) {
      throw new Error(
        `Failed to save a checkpoint: the serializer wrote the checkpoint as '${checkpointType}' and its metadata as '${metadataType}', and both have to share one type`,
      )
    }
    await this.target.write([
      upsertCheckpoint({
        thread_id: threadId,
        checkpoint_ns: namespace,
        checkpoint_id: checkpoint.id,
        parent_checkpoint_id: parentId ?? null,
        type: checkpointType,
        checkpoint: serializedCheckpoint,
        metadata: serializedMetadata,
      }),
    ])
    return { configurable: { thread_id: threadId, checkpoint_ns: namespace, checkpoint_id: checkpoint.id } }
  }

  /**
   * Saves the writes that one task made against a checkpoint, all in one transaction.
   *
   * When every write goes to one of LangGraph's special channels, such as an error or an interrupt, the writes replace
   * the task's earlier writes at their positions. Otherwise each position keeps the first value that the task saved
   * there. When two calls for one task write different numbers of positions, the positions can therefore come from
   * different calls: after a call with three writes and then a call with five, positions 0 to 2 hold the first call's
   * values and positions 3 and 4 hold the second call's values.
   *
   * @param config - The config whose `configurable` holds `thread_id` and the `checkpoint_id` that the writes belong to.
   * @param writes - The channel and value of each write, in the order that the task made them.
   * @param taskId - The identifier of the task that made the writes.
   * @param taskPath - The serialized path of that task, which orders writes when LangGraph replays them.
   */
  async putWrites(config: RunnableConfig, writes: PendingWrite[], taskId: string, taskPath?: string): Promise<void> {
    await this.setup()
    const threadId = requiredKey(config, 'thread_id', 'save writes')
    const checkpointId = requiredKey(config, 'checkpoint_id', 'save writes')
    const namespace = optionalKey(config, 'checkpoint_ns') ?? ''
    if (typeof taskId !== 'string' || taskId === '') {
      throw new TypeError('Failed to save writes: the task identifier has to be a non-empty string')
    }
    if (taskPath !== undefined && typeof taskPath !== 'string') {
      throw new TypeError('Failed to save writes: the task path has to be a string')
    }
    if (!Array.isArray(writes)) throw new TypeError('Failed to save writes: the writes have to be an array')
    const replacesEarlierWrites = writes.every(write => Object.hasOwn(WRITES_IDX_MAP, write?.[0]))
    const statements = await Promise.all(
      writes.map(async ([channel, value], index) => {
        if (typeof channel !== 'string') {
          throw new TypeError(`Failed to save writes: write ${index} names no string channel`)
        }
        const [type, serialized] = await this.serde.dumpsTyped(value)
        const special = Object.hasOwn(WRITES_IDX_MAP, channel)
        return insertWrite(
          {
            thread_id: threadId,
            checkpoint_ns: namespace,
            checkpoint_id: checkpointId,
            task_id: taskId,
            task_path: taskPath ?? '',
            idx: special ? WRITES_IDX_MAP[channel] : index,
            channel,
            type,
            value: serialized,
          },
          replacesEarlierWrites,
        )
      }),
    )
    await this.target.write(statements)
  }

  /**
   * Deletes every checkpoint and pending write of a thread, in one transaction.
   *
   * @param threadId - The identifier of the thread to delete.
   */
  async deleteThread(threadId: string): Promise<void> {
    await this.setup()
    if (typeof threadId !== 'string' || threadId === '') {
      throw new TypeError('Failed to delete a thread: the thread identifier has to be a non-empty string')
    }
    await this.target.write(deleteThreadStatements(threadId))
  }
}
