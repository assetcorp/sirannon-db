import { QueryError } from '../core/errors.js'
import type { Transaction } from '../core/transaction.js'
import type { QueryOptions, ServerExecutionTarget } from '../core/types.js'

/**
 * A statement that opens, releases, or rolls back to a named savepoint inside an interactive transaction.
 *
 * @internal
 */
export interface SavepointCommand {
  readonly kind: 'savepoint' | 'release' | 'rollbackTo'
  readonly name: string
  readonly sql: string
}

type Command =
  | SavepointCommand
  | { readonly kind: 'work'; readonly work: (tx: Transaction) => Promise<unknown> }
  | { readonly kind: 'end'; readonly commit: boolean }

interface Request {
  readonly command: Command
  resolve(value: unknown): void
  reject(err: unknown): void
}

interface Exit {
  readonly request: Request
  readonly failure?: { readonly error: unknown }
}

const SAVEPOINT_NAME = '([A-Za-z_][A-Za-z0-9_$]*|"(?:[^"]|"")+")'
const SAVEPOINT_PATTERNS: readonly [SavepointCommand['kind'], RegExp][] = [
  ['savepoint', new RegExp(String.raw`^\s*SAVEPOINT\s+${SAVEPOINT_NAME}\s*;?\s*$`, 'i')],
  ['release', new RegExp(String.raw`^\s*RELEASE\s+(?:SAVEPOINT\s+)?${SAVEPOINT_NAME}\s*;?\s*$`, 'i')],
  [
    'rollbackTo',
    new RegExp(String.raw`^\s*ROLLBACK\s+(?:TRANSACTION\s+)?TO\s+(?:SAVEPOINT\s+)?${SAVEPOINT_NAME}\s*;?\s*$`, 'i'),
  ],
]

/**
 * Returns the savepoint command that `sql` holds, or `undefined` when `sql` is any other statement.
 *
 * @param sql - One statement of an interactive transaction.
 * @returns The command and the savepoint's name, folded to lower case as SQLite compares it.
 * @internal
 */
export function savepointCommand(sql: string): SavepointCommand | undefined {
  for (const [kind, pattern] of SAVEPOINT_PATTERNS) {
    const raw = pattern.exec(sql)?.[1]
    if (raw === undefined) continue
    const name = raw.startsWith('"') ? raw.slice(1, -1).replaceAll('""', '"') : raw
    return { kind, name: name.toLowerCase(), sql }
  }
  return undefined
}

class RequestedRollback extends Error {}

class Inbox {
  private readonly queued: Request[] = []
  private waiting: ((request: Request) => void) | undefined

  push(request: Request): void {
    const waiting = this.waiting
    if (waiting === undefined) {
      this.queued.push(request)
      return
    }
    this.waiting = undefined
    waiting(request)
  }

  next(): Promise<Request> {
    const queued = this.queued.shift()
    if (queued !== undefined) return Promise.resolve(queued)
    return new Promise<Request>(resolve => {
      this.waiting = resolve
    })
  }

  refuseQueued(error: () => Error): void {
    for (const request of this.queued.splice(0)) request.reject(error())
  }
}

function rollsBackLevel(exit: Exit): boolean {
  if (exit.failure !== undefined) return true
  const { command } = exit.request
  if (command.kind === 'end') return !command.commit
  return command.kind === 'rollbackTo'
}

function targetLevel(exit: Exit, stack: readonly string[]): number {
  const { command } = exit.request
  if (exit.failure !== undefined || (command.kind !== 'release' && command.kind !== 'rollbackTo')) return -1
  return stack.lastIndexOf(command.name)
}

/**
 * Holds one transaction open on an execution target and executes the statements that arrive for it, one at a time,
 * inside the transaction's async context, so that each named savepoint opens as a nested transaction.
 *
 * @internal
 */
export class InteractiveSession {
  private readonly inbox = new Inbox()
  private ended = false

  private constructor(
    private readonly target: ServerExecutionTarget,
    private readonly closedError: () => Error,
  ) {}

  /**
   * Opens a transaction on `target` and returns the session once the target holds its writer for it.
   *
   * @param target - The database or the replication target.
   * @param options - The write concern that the commit waits for.
   * @param closedError - Returns the error for a call that arrives after the transaction ended.
   * @returns The open session.
   */
  static open(
    target: ServerExecutionTarget,
    options: QueryOptions | undefined,
    closedError: () => Error,
  ): Promise<InteractiveSession> {
    const session = new InteractiveSession(target, closedError)
    return new Promise<InteractiveSession>((resolveOpen, rejectOpen) => {
      const rollback = new RequestedRollback()
      let opened = false
      let exit: Exit | undefined
      target
        .transaction(async tx => {
          opened = true
          resolveOpen(session)
          exit = await session.serve(tx, [])
          session.finish()
          if (rollsBackLevel(exit)) throw rollback
        }, options)
        .then(
          () => exit?.request.resolve(undefined),
          (err: unknown) => {
            session.finish()
            if (!opened) {
              rejectOpen(err)
              return
            }
            if (exit === undefined) return
            if (err !== rollback) exit.request.reject(err)
            else if (exit.failure !== undefined) exit.request.reject(exit.failure.error)
            else exit.request.resolve(undefined)
          },
        )
    })
  }

  /** Whether the transaction has committed or rolled back. */
  get closed(): boolean {
    return this.ended
  }

  /** Executes `work` inside the innermost open savepoint, after every request that arrived before it. */
  run<T>(work: (tx: Transaction) => Promise<T>): Promise<T> {
    return this.send({ kind: 'work', work }) as Promise<T>
  }

  /** Opens, releases, or rolls back to a named savepoint. */
  savepoint(command: SavepointCommand): Promise<void> {
    return this.send(command).then(() => undefined)
  }

  /** Commits or rolls back the whole transaction once the earlier requests finish. */
  end(commit: boolean): Promise<void> {
    if (this.ended) return commit ? Promise.reject(this.closedError()) : Promise.resolve()
    const ending = this.send({ kind: 'end', commit }).then(() => undefined)
    this.ended = true
    return ending
  }

  private send(command: Command): Promise<unknown> {
    if (this.ended) return Promise.reject(this.closedError())
    return new Promise<unknown>((resolve, reject) => this.inbox.push({ command, resolve, reject }))
  }

  private finish(): void {
    this.ended = true
    this.inbox.refuseQueued(this.closedError)
  }

  private async serve(tx: Transaction, stack: readonly string[]): Promise<Exit> {
    for (;;) {
      const request = await this.inbox.next()
      const { command } = request
      if (command.kind === 'work') {
        try {
          request.resolve(await command.work(tx))
        } catch (err) {
          request.reject(err)
        }
        continue
      }
      if (command.kind === 'savepoint') {
        const exit = await this.nest(stack, command.name, request)
        if (exit !== undefined) return exit
        continue
      }
      if (command.kind !== 'end' && !stack.includes(command.name)) {
        request.reject(new QueryError(`no such savepoint: ${command.name}`, command.sql))
        continue
      }
      return { request }
    }
  }

  private async nest(parent: readonly string[], name: string, opener: Request): Promise<Exit | undefined> {
    const stack = [...parent, name]
    const level = parent.length
    let opening = opener
    for (;;) {
      const rollback = new RequestedRollback()
      const ended: { exit?: Exit } = {}
      const opened = opening
      try {
        await this.target.transaction(async inner => {
          opened.resolve(undefined)
          const exit = await this.serve(inner, stack)
          ended.exit = exit
          if (rollsBackLevel(exit)) throw rollback
        })
      } catch (err) {
        if (ended.exit === undefined) {
          opened.reject(err)
          return undefined
        }
        if (err !== rollback) return { request: ended.exit.request, failure: { error: err } }
      }
      const { exit } = ended
      if (exit === undefined) return undefined
      if (targetLevel(exit, stack) !== level) return exit
      if (exit.request.command.kind === 'release') {
        exit.request.resolve(undefined)
        return undefined
      }
      opening = exit.request
    }
  }
}
