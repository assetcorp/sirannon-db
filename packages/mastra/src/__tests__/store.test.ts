import type { Database } from '@delali/sirannon-db'
import { SirannonClient } from '@delali/sirannon-db/client'
import { Agent } from '@mastra/core/agent'
import { Mastra } from '@mastra/core/mastra'
import type { MastraDBMessage } from '@mastra/core/memory'
import { createMockModel } from '@mastra/core/test-utils/llm-mock'
import { createStep, createWorkflow, type WorkflowRunState } from '@mastra/core/workflows'
import { Memory } from '@mastra/memory'
import { afterEach, describe, expect, it } from 'vitest'
import { z } from 'zod'
import { SirannonStore } from '../index.js'
import { type DriverName, embeddedNode, releaseNodes } from './harness.js'

const DRIVERS: DriverName[] = ['better-sqlite3', 'node']

interface RawMessage {
  id: string
  thread_id: string
  role: string
  content: string
}

afterEach(async () => {
  await releaseNodes()
})

function textMessage(id: string, threadId: string, role: 'user' | 'assistant', text: string): MastraDBMessage {
  return {
    id,
    threadId,
    resourceId: 'reader-1',
    role,
    type: 'v2',
    createdAt: new Date(),
    content: { format: 2, parts: [{ type: 'text', text }] },
  }
}

function textOf(content: unknown): string {
  const parsed = typeof content === 'string' ? JSON.parse(content) : content
  return (parsed as { parts: { type: string; text?: string }[] }).parts
    .filter(part => part.type === 'text')
    .map(part => part.text ?? '')
    .join('')
}

function assistant(database: Database, prompts: string[]): Agent {
  const recordPrompt = (props: unknown) => {
    prompts.push(JSON.stringify(props))
  }
  return new Agent({
    id: 'assistant',
    name: 'assistant',
    instructions: 'Answer in one short sentence.',
    model: createMockModel({ mockText: 'Noted.', version: 'v2', spyGenerate: recordPrompt, spyStream: recordPrompt }),
    memory: new Memory({
      storage: new SirannonStore({ id: 'assistant-memory', database }),
      options: { lastMessages: 20 },
    }),
  })
}

const approve = createStep({
  id: 'approve',
  inputSchema: z.object({ amount: z.number() }),
  outputSchema: z.object({ amount: z.number(), approved: z.boolean() }),
  resumeSchema: z.object({ approved: z.boolean() }),
  execute: async ({ inputData, resumeData, suspend }) => {
    if (resumeData === undefined) return suspend({})
    return { amount: inputData.amount, approved: resumeData.approved }
  },
})

const approvalFlow = createWorkflow({
  id: 'approval',
  inputSchema: z.object({ amount: z.number() }),
  outputSchema: z.object({ amount: z.number(), approved: z.boolean() }),
})
  .then(approve)
  .commit()

function approvalMastra(database: Database): Mastra {
  return new Mastra({
    storage: new SirannonStore({ id: 'approvals', database }),
    workflows: { approvalFlow },
    logger: false,
  })
}

function runningSnapshot(runId: string): WorkflowRunState {
  return {
    runId,
    status: 'running',
    value: {},
    context: { input: {} },
    serializedStepGraph: [],
    activePaths: [],
    activeStepsPath: {},
    suspendedPaths: {},
    resumeLabels: {},
    waitingPaths: {},
    timestamp: Date.now(),
  } as unknown as WorkflowRunState
}

async function memoryOf(store: SirannonStore) {
  await store.init()
  const memory = await store.getStore('memory')
  if (memory === undefined) throw new Error('The store has no memory domain')
  return memory
}

async function saveThreads(store: SirannonStore, ids: string[]): Promise<void> {
  const memory = await memoryOf(store)
  const now = new Date()
  for (const id of ids) {
    await memory.saveThread({
      thread: { id, resourceId: 'reader-1', title: id, metadata: {}, createdAt: now, updatedAt: now },
    })
  }
}

describe.each(DRIVERS)('SirannonStore on an embedded database with the %s driver', driver => {
  it('gives an agent its memory back after a restart, and every message matches the file', async () => {
    const node = embeddedNode(driver)
    const memory = { thread: 'chat-1', resource: 'reader-1' }
    await assistant(await node.open(), []).generate('My favourite colour is teal.', { memory })

    const prompts: string[] = []
    const restarted = assistant(await node.restart(), prompts)
    await restarted.generate('Which colour do I like?', { memory })
    expect(prompts.some(prompt => prompt.includes('My favourite colour is teal.'))).toBe(true)

    const recalled = await (await restarted.getMemory())?.recall({ threadId: 'chat-1', resourceId: 'reader-1' })
    const stored = node.readRaw<RawMessage>(
      'SELECT id, thread_id, role, content FROM mastra_messages WHERE thread_id = ? ORDER BY "createdAt", rowid',
      ['chat-1'],
    )
    expect(stored.map(row => [row.role, textOf(row.content)])).toEqual([
      ['user', 'My favourite colour is teal.'],
      ['assistant', 'Noted.'],
      ['user', 'Which colour do I like?'],
      ['assistant', 'Noted.'],
    ])
    expect(recalled?.messages.map(message => [message.id, message.role, textOf(message.content)])).toEqual(
      stored.map(row => [row.id, row.role, textOf(row.content)]),
    )
    expect(node.readRaw('SELECT id, "resourceId" FROM mastra_threads')).toEqual([
      { id: 'chat-1', resourceId: 'reader-1' },
    ])
  })

  it('resumes a workflow that was suspended before a restart from its stored snapshot', async () => {
    const node = embeddedNode(driver)
    const run = await approvalMastra(await node.open())
      .getWorkflow('approvalFlow')
      .createRun()
    const started = await run.start({ inputData: { amount: 40 } })
    expect(started.status).toBe('suspended')

    const mastra = approvalMastra(await node.restart())
    const resumed = await (await mastra.getWorkflow('approvalFlow').createRun({ runId: run.runId })).resume({
      step: 'approve',
      resumeData: { approved: true },
    })
    expect(resumed.status).toBe('success')
    expect(resumed.status === 'success' ? resumed.result : undefined).toEqual({ amount: 40, approved: true })

    const workflows = await mastra.getStorage()?.getStore('workflows')
    const stored = await workflows?.getWorkflowRunById({ runId: run.runId, workflowName: 'approval' })
    const snapshot = typeof stored?.snapshot === 'string' ? JSON.parse(stored.snapshot) : stored?.snapshot
    expect(snapshot?.status).toBe('success')
  })

  it('stores a workflow run that keeps its state in the second storage version', async () => {
    const node = embeddedNode(driver)
    const doubled = createStep({
      id: 'double',
      inputSchema: z.object({ amount: z.number() }),
      outputSchema: z.object({ amount: z.number() }),
      execute: async ({ inputData }) => ({ amount: inputData.amount * 2 }),
    })
    const doubling = createWorkflow({
      id: 'doubling',
      inputSchema: z.object({ amount: z.number() }),
      outputSchema: z.object({ amount: z.number() }),
      options: { storageVersion: 2 },
    })
      .then(doubled)
      .commit()
    const mastra = new Mastra({
      storage: new SirannonStore({ id: 'versioned', database: await node.open() }),
      workflows: { doubling },
      logger: false,
    })

    const run = await mastra.getWorkflow('doubling').createRun()
    const result = await run.start({ inputData: { amount: 21 } })
    expect(result.status === 'success' ? result.result : result.status).toEqual({ amount: 42 })

    const stored = node.readRaw<{ run_id: string; stateSeq: number }>(
      'SELECT run_id, stateSeq FROM mastra_workflow_runs WHERE workflow_name = ?',
      ['doubling'],
    )
    expect(stored.map(row => row.run_id)).toEqual([run.runId])
    expect(stored[0]?.stateSeq).toBeGreaterThan(0)
  })

  it('keeps a Knowledge page written in a transaction and drops the one whose nested transaction failed', async () => {
    const node = embeddedNode(driver)
    const store = new SirannonStore({ id: 'knowledge', database: await node.open() })
    await store.init()
    const knowledge = await store.getStore('knowledge')
    if (knowledge === undefined) throw new Error('The store has no knowledge domain')
    const provenance = { author: 'host' }

    await knowledge.transaction(async view => {
      const { scope } = await view.materializeScope({
        address: 'team:docs',
        declaration: 'team:$teamId',
        name: 'Docs team',
        provenance,
      })
      await view.createPage({ parentId: scope.id, key: 'onboarding', name: 'Onboarding', body: 'Read it.', provenance })
      await expect(
        view.transaction(async inner => {
          await inner.createPage({ parentId: scope.id, key: 'draft', name: 'Draft', provenance })
          throw new Error('abandon the draft')
        }),
      ).rejects.toThrow('abandon the draft')
      await view.createPage({ parentId: scope.id, key: 'glossary', name: 'Glossary', provenance })
    })

    expect(node.readRaw('SELECT key, name FROM mastra_knowledge_pages WHERE isScope = 0 ORDER BY key')).toEqual([
      { key: 'glossary', name: 'Glossary' },
      { key: 'onboarding', name: 'Onboarding' },
    ])
  })

  it('keeps every step result when two stores update one workflow run at the same time', async () => {
    const node = embeddedNode(driver)
    const database = await node.open()
    const first = new SirannonStore({ id: 'first', database })
    const second = new SirannonStore({ id: 'second', database })
    await first.init()
    await second.init()
    const [left, right] = await Promise.all([first.getStore('workflows'), second.getStore('workflows')])
    if (left === undefined || right === undefined) throw new Error('The store has no workflows domain')
    await left.persistWorkflowSnapshot({
      workflowName: 'fanout',
      runId: 'fanout-1',
      snapshot: runningSnapshot('fanout-1'),
    })

    await Promise.all(
      Array.from({ length: 20 }, (_, index) =>
        (index % 2 === 0 ? left : right).updateWorkflowResults({
          workflowName: 'fanout',
          runId: 'fanout-1',
          stepId: `step-${index}`,
          result: { status: 'success', output: { index }, payload: {}, startedAt: 1, endedAt: 2 },
          requestContext: {},
        }),
      ),
    )

    const [row] = node.readRaw<{ snapshot: string }>(
      "SELECT json(snapshot) AS snapshot FROM mastra_workflow_snapshot WHERE run_id = 'fanout-1'",
    )
    const context = JSON.parse(row?.snapshot ?? '{}').context as Record<string, { output?: { index: number } }>
    expect(Array.from({ length: 20 }, (_, index) => context[`step-${index}`]?.output?.index)).toEqual(
      Array.from({ length: 20 }, (_, index) => index),
    )
  })

  it('stores every message exactly once when many callers save to one thread at the same time', async () => {
    const node = embeddedNode(driver)
    const store = new SirannonStore({ id: 'busy', database: await node.open() })
    await saveThreads(store, ['busy'])
    const memory = await memoryOf(store)

    await Promise.all(
      Array.from({ length: 30 }, (_, caller) =>
        memory.saveMessages({
          messages: [
            textMessage(`m-${caller}-a`, 'busy', 'user', `question ${caller}`),
            textMessage(`m-${caller}-b`, 'busy', 'assistant', `answer ${caller}`),
          ],
        }),
      ),
    )

    const stored = node.readRaw<{ id: string }>("SELECT id FROM mastra_messages WHERE thread_id = 'busy'")
    expect(new Set(stored.map(row => row.id)).size).toBe(60)
    expect(stored).toHaveLength(60)
    const listed = await memory.listMessages({ threadId: 'busy', perPage: false })
    expect(listed.messages.map(message => message.id).sort()).toEqual(stored.map(row => row.id).sort())
  })

  it('writes none of a batch of messages when the database refuses one of them', async () => {
    const node = embeddedNode(driver)
    const store = new SirannonStore({ id: 'refusals', database: await node.open() })
    const memory = await memoryOf(store)
    node.writeRaw(
      `CREATE TRIGGER refuse_poison BEFORE INSERT ON mastra_messages WHEN NEW.id = 'poison'
       BEGIN SELECT RAISE(ABORT, 'poisoned message'); END`,
    )

    await expect(
      memory.saveMessages({
        messages: [
          textMessage('fine-1', 'refusals', 'user', 'one'),
          textMessage('poison', 'refusals', 'user', 'two'),
          textMessage('fine-2', 'refusals', 'user', 'three'),
        ],
      }),
    ).rejects.toThrow()
    expect(node.readRaw('SELECT id FROM mastra_messages')).toEqual([])
  })

  it('rolls back a thread clone that fails partway, and copies nothing', async () => {
    const node = embeddedNode(driver)
    const store = new SirannonStore({ id: 'clones', database: await node.open() })
    await saveThreads(store, ['source', 'taken'])
    const memory = await memoryOf(store)
    await memory.saveMessages({
      messages: [textMessage('s-1', 'source', 'user', 'hello'), textMessage('s-2', 'source', 'assistant', 'hi')],
    })

    await expect(memory.cloneThread({ sourceThreadId: 'source', newThreadId: 'taken' })).rejects.toThrow(
      /already exists/,
    )
    expect(node.readRaw("SELECT id FROM mastra_messages WHERE thread_id = 'taken'")).toEqual([])

    const clone = await memory.cloneThread({ sourceThreadId: 'source', newThreadId: 'copy' })
    expect(clone.thread.id).toBe('copy')
    expect(node.readRaw("SELECT count(*) AS n FROM mastra_messages WHERE thread_id = 'copy'")).toEqual([{ n: 2 }])
  })

  it('reads a missing thread as empty', async () => {
    const node = embeddedNode(driver)
    const memory = await memoryOf(new SirannonStore({ id: 'missing', database: await node.open() }))
    expect(await memory.getThreadById({ threadId: 'nobody' })).toBeNull()
    expect((await memory.listMessages({ threadId: 'nobody' })).messages).toEqual([])
    await memory.deleteThread({ threadId: 'nobody' })
  })

  it('refuses a read-only database and leaves the database open when the store closes', async () => {
    const node = embeddedNode(driver)
    const database = await node.open()
    const store = new SirannonStore({ id: 'closing', database })
    await store.init()
    await store.close()
    expect(await database.query("SELECT name FROM sqlite_master WHERE name = 'mastra_threads'")).toEqual([
      { name: 'mastra_threads' },
    ])
    const memory = await store.getStore('memory')
    await expect(memory?.getThreadById({ threadId: 'any' })).rejects.toThrow(/closed/)

    const readOnly = await node.registry().open('reader', node.path, { readOnly: true })
    expect(() => new SirannonStore({ id: 'read-only', database: readOnly })).toThrow(/read-only/)
    expect(() => new SirannonStore({ id: 'nothing', database: {} as Database })).toThrow(TypeError)
    for (const maxRetries of [0, -1, 1.5, Number.NaN, Number.POSITIVE_INFINITY]) {
      expect(() => new SirannonStore({ id: 'no-tries', database, maxRetries })).toThrow(RangeError)
    }
    await saveThreads(new SirannonStore({ id: 'single-try', database, maxRetries: 1 }), ['one-try'])
    expect(await database.query("SELECT id FROM mastra_threads WHERE id = 'one-try'")).toEqual([{ id: 'one-try' }])
    const client = new SirannonClient('http://127.0.0.1:9')
    const remote = client.database('agents') as unknown as Database
    expect(() => new SirannonStore({ id: 'remote', database: remote })).toThrow(/RemoteDatabase/)
    client.close()
    const inMemory = await node.registry().open('scratch', ':memory:')
    expect(() => new SirannonStore({ id: 'in-memory', database: inMemory })).toThrow(/in-memory/)
    if (driver === 'node') {
      for (const uri of [`file:${node.path}-a?mode=memory#part`, `file:${node.path}-b?mode=%6demory`]) {
        const database = await node.registry().open(`uri-${uri.length}`, uri)
        expect(() => new SirannonStore({ id: 'uri', database })).toThrow(/in-memory/)
      }
    }
  })
})
