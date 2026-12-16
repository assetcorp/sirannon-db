import type { Database, Transaction } from '@delali/sirannon-db'

export type SavepointCommand =
  | { readonly kind: 'savepoint'; readonly name: string }
  | { readonly kind: 'release'; readonly name: string }
  | { readonly kind: 'rollbackTo'; readonly name: string }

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
const SAVEPOINT_PATTERN = new RegExp(String.raw`^\s*SAVEPOINT\s+${SAVEPOINT_NAME}\s*;?\s*$`, 'i')
const RELEASE_PATTERN = new RegExp(String.raw`^\s*RELEASE\s+(?:SAVEPOINT\s+)?${SAVEPOINT_NAME}\s*;?\s*$`, 'i')
const ROLLBACK_TO_PATTERN = new RegExp(
  String.raw`^\s*ROLLBACK\s+(?:TRANSACTION\s+)?TO\s+(?:SAVEPOINT\s+)?${SAVEPOINT_NAME}\s*;?\s*$`,
  'i',
)

function savepointName(raw: string): string {
  const unquoted = raw.startsWith('"') ? raw.slice(1, -1).replaceAll('""', '"') : raw
  return unquoted.toLowerCase()
}

export function savepointCommand(sql: string): SavepointCommand | undefined {
  const opened = SAVEPOINT_PATTERN.exec(sql)?.[1]
  if (opened !== undefined) return { kind: 'savepoint', name: savepointName(opened) }
  const released = RELEASE_PATTERN.exec(sql)?.[1]
  if (released !== undefined) return { kind: 'release', name: savepointName(released) }
  const rolledBack = ROLLBACK_TO_PATTERN.exec(sql)?.[1]
  if (rolledBack !== undefined) return { kind: 'rollbackTo', name: savepointName(rolledBack) }
  return undefined
}

class RequestedRollback extends Error {
  constructor() {
    super('The caller rolled the transaction back')
    this.name = 'RequestedRollback'
  }
}

function closedTransactionError(): Error {
  return new Error('This transaction has already committed or rolled back, so it executes no further statements')
}

function noSuchSavepoint(name: string): Error {
  return new Error(`no such savepoint: ${name}`)
}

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

  refuseQueued(): void {
    for (const request of this.queued.splice(0)) request.reject(closedTransactionError())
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

export class TransactionSession {
  private readonly inbox = new Inbox()
  private ended = false

  private constructor(private readonly database: Database) {}

  static open(database: Database): Promise<TransactionSession> {
    const session = new TransactionSession(database)
    return new Promise<TransactionSession>((resolveOpen, rejectOpen) => {
      const rollback = new RequestedRollback()
      let opened = false
      let exit: Exit | undefined
      database
        .transaction(async tx => {
          opened = true
          resolveOpen(session)
          exit = await session.serve(tx, [])
          session.finish()
          if (rollsBackLevel(exit)) throw rollback
        })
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

  get closed(): boolean {
    return this.ended
  }

  run<T>(work: (tx: Transaction) => Promise<T>): Promise<T> {
    return this.send({ kind: 'work', work }) as Promise<T>
  }

  savepoint(command: SavepointCommand): Promise<void> {
    return this.send(command).then(() => undefined)
  }

  end(commit: boolean): Promise<void> {
    if (this.ended) return commit ? Promise.reject(closedTransactionError()) : Promise.resolve()
    const ending = this.send({ kind: 'end', commit }).then(() => undefined)
    this.ended = true
    return ending
  }

  private send(command: Command): Promise<unknown> {
    if (this.ended) return Promise.reject(closedTransactionError())
    return new Promise<unknown>((resolve, reject) => this.inbox.push({ command, resolve, reject }))
  }

  private finish(): void {
    this.ended = true
    this.inbox.refuseQueued()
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
        request.reject(noSuchSavepoint(command.name))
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
        await this.database.transaction(async inner => {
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
