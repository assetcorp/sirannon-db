import { MessageChannel, type MessagePort, Worker } from 'node:worker_threads'
import { SirannonError } from '../errors.js'
import type { WorkerResponse } from './protocol.js'
import { resolveWorkerScript } from './resolve-entry.js'

interface Slot {
  thread: Worker
  clients: Set<(error: Error) => void>
  waiting?: Set<() => void>
  stopping?: Promise<number>
}

interface WriterChannel {
  port: Worker | MessagePort
  release(close?: Promise<unknown>): Promise<void>
}

const pools = new WeakMap<object, Set<Slot>>()

function startSlot(slots: Set<Slot>, shared: boolean): Slot {
  const script = resolveWorkerScript()
  const thread = new Worker(script.url, { execArgv: script.execArgv, workerData: { shared } })
  const slot: Slot = { thread, clients: new Set() }
  slots.add(slot)
  let failure: Error | undefined
  thread.on('error', error => {
    failure = new SirannonError(error instanceof Error ? error.message : String(error), 'WRITER_WORKER_EXIT')
    failure.cause = error
    slot.stopping ??= thread.terminate()
  })
  thread.once('exit', code => {
    slots.delete(slot)
    for (const wake of slot.waiting ?? []) wake()
    const error = failure ?? new SirannonError(`Writer worker exited with code ${code}`, 'WRITER_WORKER_EXIT')
    for (const notify of [...slot.clients]) notify(error)
    slot.clients.clear()
  })
  if (shared) thread.unref()
  return slot
}

async function waitForSlot(slots: Set<Slot>, signal: AbortSignal): Promise<void> {
  const stopping = [...slots]
  await new Promise<void>(resolve => {
    function wake(): void {
      signal.removeEventListener('abort', wake)
      for (const slot of stopping) slot.waiting?.delete(wake)
      resolve()
    }
    for (const slot of stopping) {
      slot.waiting ??= new Set()
      slot.waiting.add(wake)
    }
    signal.addEventListener('abort', wake, { once: true })
  })
}

/**
 * Opens a private request channel on a dedicated thread or a thread from the registry's pool.
 *
 * @param pool - The registry's thread limit, or undefined for a dedicated thread.
 * @param signal - Cancels the wait for a thread when the open deadline passes.
 * @param receive - Handles replies for this connection.
 * @param fail - Handles a thread exit.
 * @returns The channel and the function that releases it.
 * @internal
 */
export async function acquireWriterChannel(
  pool: { size: number } | undefined,
  signal: AbortSignal,
  receive: (reply: WorkerResponse) => void,
  fail: (error: Error) => void,
): Promise<WriterChannel> {
  const slots = (pool && pools.get(pool)) ?? new Set<Slot>()
  if (pool) pools.set(pool, slots)
  let slot: Slot | undefined
  while (!slot) {
    signal.throwIfAborted()
    if (slots.size < (pool?.size ?? 1)) slot = startSlot(slots, pool !== undefined)
    else {
      for (const candidate of slots) {
        if (!candidate.stopping && (!slot || candidate.clients.size < slot.clients.size)) slot = candidate
      }
      if (!slot) await waitForSlot(slots, signal)
    }
  }
  const selected = slot
  const channel = pool ? new MessageChannel() : undefined
  if (channel) selected.thread.postMessage(channel.port2, [channel.port2])
  const port = channel?.port1 ?? selected.thread
  port.on('message', receive)
  selected.clients.add(fail)
  return {
    port,
    async release(close) {
      let confirmed = close === undefined
      try {
        if (close) {
          await close
          confirmed = true
        }
      } finally {
        selected.clients.delete(fail)
        port.off('message', receive)
        channel?.port1.close()
        if (slots.has(selected) && selected.clients.size === 0) {
          selected.stopping ??= selected.thread.terminate()
          if (confirmed) await selected.stopping
        }
      }
    },
  }
}
