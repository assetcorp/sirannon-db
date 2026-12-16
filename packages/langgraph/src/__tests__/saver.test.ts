import { Sirannon } from '@delali/sirannon-db'
import { betterSqlite3 } from '@delali/sirannon-db/driver/better-sqlite3'
import type { RunnableConfig } from '@langchain/core/runnables'
import { Annotation, Command, END, interrupt, START, StateGraph } from '@langchain/langgraph'
import {
  type Checkpoint,
  type CheckpointMetadata,
  type CheckpointTuple,
  emptyCheckpoint,
  JsonPlusSerializer,
  MemorySaver,
} from '@langchain/langgraph-checkpoint'
import { afterEach, describe, expect, it } from 'vitest'
import { type SirannonDatabase, SirannonSaver } from '../index.js'
import { type DeploymentKind, deployment, readRaw, releaseDeployments, writeRaw } from './harness.js'

const KINDS: DeploymentKind[] = ['embedded', 'websocket', 'http']

interface RawCheckpoint {
  thread_id: string
  checkpoint_ns: string
  checkpoint_id: string
  parent_checkpoint_id: string | null
  type: string
  checkpoint: Uint8Array
  metadata: Uint8Array
}

interface RawWrite {
  task_id: string
  idx: number
  channel: string
  type: string
  value: Uint8Array
}

const independentSerde = new JsonPlusSerializer()

const ReviewState = Annotation.Root({
  notes: Annotation<string[]>({ reducer: (left, right) => left.concat(right), default: () => [] }),
  approved: Annotation<boolean | undefined>(),
})

function reviewGraph(database: SirannonDatabase) {
  return new StateGraph(ReviewState)
    .addNode('draft', state => ({ notes: [`draft after ${state.notes.length} notes`] }))
    .addNode('review', () => {
      const decision = interrupt('Approve the draft?')
      return { approved: decision === 'approve', notes: [`review said ${String(decision)}`] }
    })
    .addEdge(START, 'draft')
    .addEdge('draft', 'review')
    .addEdge('review', END)
    .compile({ checkpointer: new SirannonSaver(database) })
}

async function collect(iterable: AsyncIterable<CheckpointTuple>): Promise<CheckpointTuple[]> {
  const tuples: CheckpointTuple[] = []
  for await (const tuple of iterable) tuples.push(tuple)
  return tuples
}

function checkpointAt(step: number): Checkpoint {
  const id = `00000000-0000-6000-8000-${String(step).padStart(12, '0')}`
  return { ...emptyCheckpoint(), id, channel_values: { step } }
}

function metadataAt(step: number, source: CheckpointMetadata['source'] = 'loop'): CheckpointMetadata {
  return { source, step, parents: {} }
}

function putAt(saver: SirannonSaver, threadId: string, step: number): Promise<RunnableConfig> {
  return saver.put({ configurable: { thread_id: threadId } }, checkpointAt(step), metadataAt(step), {})
}

function byTaskAndChannel(writes: readonly unknown[][]): unknown[][] {
  return [...writes].sort((a, b) => `${a[0]}|${a[1]}`.localeCompare(`${b[0]}|${b[1]}`))
}

async function independentCheckpoints(path: string, threadId: string) {
  const rows = readRaw<RawCheckpoint>(
    path,
    'SELECT * FROM langgraph_checkpoints WHERE thread_id = ? ORDER BY checkpoint_id DESC',
    [threadId],
  )
  return Promise.all(
    rows.map(async row => {
      const writes = readRaw<RawWrite>(
        path,
        'SELECT task_id, idx, channel, type, value FROM langgraph_writes WHERE thread_id = ? AND checkpoint_ns = ? AND checkpoint_id = ?',
        [row.thread_id, row.checkpoint_ns, row.checkpoint_id],
      )
      return {
        id: row.checkpoint_id,
        parent: row.parent_checkpoint_id ?? undefined,
        checkpoint: await independentSerde.loadsTyped(row.type, row.checkpoint),
        metadata: await independentSerde.loadsTyped(row.type, row.metadata),
        writes: byTaskAndChannel(
          await Promise.all(
            writes.map(async write => [
              write.task_id,
              write.channel,
              await independentSerde.loadsTyped(write.type, write.value),
            ]),
          ),
        ),
      }
    }),
  )
}

afterEach(async () => {
  await releaseDeployments()
})

describe.each(KINDS)('SirannonSaver on a %s database', kind => {
  it('resumes a graph paused at an interrupt after a restart, and each checkpoint matches the file', async () => {
    const node = deployment(kind)
    const config = { configurable: { thread_id: 'review-1' } }
    await reviewGraph(await node.open()).invoke({ notes: ['brief'] }, config)

    const graph = reviewGraph(await node.restart())
    const paused = await graph.getState(config)
    expect(paused.next).toEqual(['review'])
    expect(paused.values).toEqual({ notes: ['brief', 'draft after 1 notes'] })

    const finished = await graph.invoke(new Command({ resume: 'approve' }), config)
    expect(finished).toEqual({ notes: ['brief', 'draft after 1 notes', 'review said approve'], approved: true })

    const saver = new SirannonSaver(await node.restart())
    const listed = await collect(saver.list(config))
    expect(listed.length).toBeGreaterThanOrEqual(4)
    expect(
      listed.map(tuple => ({
        id: tuple.config.configurable?.checkpoint_id,
        parent: tuple.parentConfig?.configurable?.checkpoint_id,
        checkpoint: tuple.checkpoint,
        metadata: tuple.metadata,
        writes: byTaskAndChannel(tuple.pendingWrites ?? []),
      })),
    ).toEqual(await independentCheckpoints(node.path, 'review-1'))
  })

  it('commits each putWrites call whole when many calls race on one task', async () => {
    const node = deployment(kind)
    const saver = new SirannonSaver(await node.open())
    const parent = await putAt(saver, 'race', 1)
    await Promise.all(
      Array.from({ length: 24 }, (_, caller) =>
        saver.putWrites(
          parent,
          Array.from({ length: 5 }, (_, position) => [`channel-${position}`, { caller, position }]),
          'task-a',
        ),
      ),
    )

    const rows = readRaw<RawWrite>(node.path, 'SELECT task_id, idx, channel, type, value FROM langgraph_writes')
    expect(rows).toHaveLength(5)
    const values: { caller: number; position: number }[] = await Promise.all(
      rows.map(row => independentSerde.loadsTyped(row.type, row.value)),
    )
    const callers = new Set(values.map(value => value.caller))
    expect(callers.size).toBe(1)
    const [winner] = [...callers]
    const tuple = await saver.getTuple(parent)
    expect(tuple?.pendingWrites?.map(write => write[2])).toEqual(
      [0, 1, 2, 3, 4].map(position => ({ caller: winner, position })),
    )
  })

  it('leaves no row behind when the database refuses one statement of a write', async () => {
    const node = deployment(kind)
    const saver = new SirannonSaver(await node.open())
    await saver.setup()
    writeRaw(
      node.path,
      `CREATE TRIGGER refuse_poison BEFORE INSERT ON langgraph_writes WHEN NEW.channel = 'poison'
       BEGIN SELECT RAISE(ABORT, 'poisoned write'); END`,
    )
    const parent = await putAt(saver, 'partial', 1)

    const writes: [string, number][] = [
      ['first', 1],
      ['poison', 2],
      ['third', 3],
    ]
    await expect(saver.putWrites(parent, writes, 'task-a')).rejects.toThrow(/poisoned write/)
    expect(readRaw(node.path, 'SELECT * FROM langgraph_writes')).toEqual([])

    writeRaw(
      node.path,
      `CREATE TRIGGER refuse_delete BEFORE DELETE ON langgraph_writes BEGIN SELECT RAISE(ABORT, 'kept writes'); END`,
    )
    await saver.putWrites(parent, [['first', 1]], 'task-a')
    await expect(saver.deleteThread('partial')).rejects.toThrow(/kept writes/)
    expect(readRaw(node.path, 'SELECT checkpoint_id FROM langgraph_checkpoints')).toHaveLength(1)
    expect(readRaw(node.path, 'SELECT channel FROM langgraph_writes')).toEqual([{ channel: 'first' }])
  })

  it('returns binary values byte for byte, including bytes that are not UTF-8', async () => {
    const node = deployment(kind)
    const saver = new SirannonSaver(await node.open())
    const payload = new Uint8Array(70_000)
    for (let index = 0; index < payload.length; index++) payload[index] = (index * 131 + 7) % 256
    payload[0] = 0xff
    payload[1] = 0xfe
    const parent = await putAt(saver, 'bytes', 1)
    await saver.putWrites(parent, [['blob', payload]], 'task-a')

    const restarted = new SirannonSaver(await node.restart())
    const loaded = (await restarted.getTuple(parent))?.pendingWrites?.[0]?.[2]
    expect(loaded).toBeInstanceOf(Uint8Array)
    expect(Buffer.from(loaded as Uint8Array).equals(Buffer.from(payload))).toBe(true)
    const [stored] = readRaw<RawWrite>(node.path, 'SELECT type, value FROM langgraph_writes')
    expect(stored?.type).toBe('bytes')
    expect(Buffer.from(stored?.value ?? new Uint8Array()).equals(Buffer.from(payload))).toBe(true)
  })

  it('lists across pages newest first, with limit, before, and a metadata filter', async () => {
    const node = deployment(kind)
    const saver = new SirannonSaver(await node.open())
    let config: RunnableConfig = { configurable: { thread_id: 'long' } }
    for (let step = 1; step <= 230; step++) {
      config = await saver.put(config, checkpointAt(step), metadataAt(step, step % 3 === 0 ? 'update' : 'loop'), {})
    }
    await saver.put({ configurable: { thread_id: 'other' } }, checkpointAt(999), metadataAt(999, 'update'), {})

    const thread = { configurable: { thread_id: 'long' } }
    const expected = readRaw<{ checkpoint_id: string }>(
      node.path,
      "SELECT checkpoint_id FROM langgraph_checkpoints WHERE thread_id = 'long' ORDER BY checkpoint_id DESC",
    ).map(row => row.checkpoint_id)
    const idsOf = (tuples: CheckpointTuple[]) => tuples.map(tuple => tuple.config.configurable?.checkpoint_id)

    expect(idsOf(await collect(saver.list(thread)))).toEqual(expected)
    expect(idsOf(await collect(saver.list(thread, { limit: 120 })))).toEqual(expected.slice(0, 120))
    const before = { configurable: { checkpoint_id: expected[150] } }
    expect(idsOf(await collect(saver.list(thread, { before, limit: 10 })))).toEqual(expected.slice(151, 161))

    const updates = await collect(saver.list(thread, { filter: { source: 'update' } }))
    expect(updates.map(tuple => tuple.metadata?.step)).toEqual(
      Array.from({ length: 76 }, (_, index) => 228 - index * 3),
    )
    const everyThread = await collect(saver.list({}, { filter: { step: 999 } }))
    expect(everyThread.map(tuple => tuple.config.configurable?.thread_id)).toEqual(['other'])
    expect(await collect(saver.list(thread, { limit: 0 }))).toEqual([])
  })

  it('names the damaged checkpoint when its stored bytes are malformed, and keeps other threads readable', async () => {
    const node = deployment(kind)
    const saver = new SirannonSaver(await node.open())
    const damaged = await putAt(saver, 'damaged', 1)
    const healthy = await putAt(saver, 'healthy', 2)
    writeRaw(node.path, "UPDATE langgraph_checkpoints SET checkpoint = x'7b226e6f7420' WHERE thread_id = 'damaged'")

    const error = await saver.getTuple(damaged).catch((err: unknown) => err)
    expect(error).toBeInstanceOf(Error)
    expect((error as Error).message).toContain(
      `checkpoint '${damaged.configurable?.checkpoint_id}' of thread 'damaged'`,
    )
    expect((await saver.getTuple(healthy))?.checkpoint.channel_values).toEqual({ step: 2 })
  })

  it('reads a missing thread as empty and refuses configs that name no thread', async () => {
    const node = deployment(kind)
    const saver = new SirannonSaver(await node.open())
    expect(await saver.getTuple({ configurable: { thread_id: 'nobody' } })).toBeUndefined()
    expect(await collect(saver.list({ configurable: { thread_id: 'nobody' } }))).toEqual([])
    await saver.deleteThread('nobody')

    await expect(saver.getTuple({ configurable: {} })).rejects.toThrow(/configurable\.thread_id/)
    await expect(saver.put({}, checkpointAt(1), metadataAt(1), {})).rejects.toThrow(/configurable\.thread_id/)
    await expect(saver.putWrites({ configurable: { thread_id: 't' } }, [['a', 1]], 'task')).rejects.toThrow(
      /configurable\.checkpoint_id/,
    )
    await expect(saver.getTuple({ configurable: { thread_id: { id: 1 } } })).rejects.toThrow(TypeError)
    await expect(collect(saver.list({}, { limit: -1 }))).rejects.toThrow(RangeError)
    expect(readRaw(node.path, 'SELECT * FROM langgraph_checkpoints')).toEqual([])
  })

  it('reads an empty checkpoint_id as the latest checkpoint, as the reference in-memory saver does', async () => {
    const node = deployment(kind)
    const saver = new SirannonSaver(await node.open())
    const reference = new MemorySaver()
    for (const target of [saver, reference]) {
      let config: RunnableConfig = { configurable: { thread_id: 'blank-id', checkpoint_id: '' } }
      for (let step = 1; step <= 3; step++) {
        config = await target.put(config, checkpointAt(step), metadataAt(step), {})
      }
    }
    const blank = { configurable: { thread_id: 'blank-id', checkpoint_id: '' } }
    const summary = (tuple: CheckpointTuple | undefined) => ({
      id: tuple?.config.configurable?.checkpoint_id,
      parent: tuple?.parentConfig?.configurable?.checkpoint_id,
      values: tuple?.checkpoint.channel_values,
    })

    const latest = await saver.getTuple(blank)
    expect(summary(latest)).toEqual(summary(await reference.getTuple(blank)))
    expect(latest?.checkpoint.channel_values).toEqual({ step: 3 })
    const everyCheckpoint = (tuples: CheckpointTuple[]) =>
      tuples.map(tuple => ({ id: tuple.config.configurable?.checkpoint_id, values: tuple.checkpoint.channel_values }))
    const blankBefore = { before: { configurable: { checkpoint_id: '' } } }
    const listed = everyCheckpoint(await collect(saver.list(blank, blankBefore)))
    expect(listed).toHaveLength(3)
    expect(listed).toEqual(everyCheckpoint(await collect(reference.list(blank, blankBefore))))
    expect(readRaw(node.path, 'SELECT parent_checkpoint_id FROM langgraph_checkpoints ORDER BY checkpoint_id')).toEqual(
      [
        { parent_checkpoint_id: null },
        { parent_checkpoint_id: checkpointAt(1).id },
        { parent_checkpoint_id: checkpointAt(2).id },
      ],
    )
  })

  it('deletes every row of one thread and leaves the other threads whole', async () => {
    const node = deployment(kind)
    const saver = new SirannonSaver(await node.open())
    for (const threadId of ['keep', 'drop']) {
      await saver.putWrites(await putAt(saver, threadId, 1), [['notes', threadId]], 'task-a')
    }
    await saver.deleteThread('drop')

    expect(readRaw(node.path, 'SELECT DISTINCT thread_id FROM langgraph_checkpoints')).toEqual([{ thread_id: 'keep' }])
    expect(readRaw(node.path, 'SELECT DISTINCT thread_id FROM langgraph_writes')).toEqual([{ thread_id: 'keep' }])
  })
})

describe('SirannonSaver on an embedded in-memory database', () => {
  it('refuses the database with a TypeError before LangGraph calls it', async () => {
    const sirannon = new Sirannon({ driver: betterSqlite3() })
    try {
      const database = await sirannon.open('scratch', ':memory:')
      expect(() => new SirannonSaver(database)).toThrow(/in-memory/)
    } finally {
      await sirannon.shutdown()
    }
  })
})

describe.each(['websocket', 'http'] as const)('SirannonSaver on a %s server that refuses SQL', kind => {
  it('fails the first call with the server refusal and creates no table', async () => {
    const node = deployment(kind, { acceptSql: false })
    const saver = new SirannonSaver(await node.open())
    await expect(saver.getTuple({ configurable: { thread_id: 't' } })).rejects.toThrow(/SQL/)
    expect(readRaw(node.path, "SELECT name FROM sqlite_master WHERE name LIKE 'langgraph_%'")).toEqual([])
  })
})
