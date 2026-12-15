import type { RemoteDatabase, RemoteTransaction } from '@delali/sirannon-db/client'
import type {
  SqliteClient,
  SqliteResultSet,
  SqliteStatement,
  SqliteTransaction,
  SqliteTransactionMode,
} from '@mastra/libsql'
import { statementShape } from './statement-shape.js'
import {
  changesResult,
  emptyResult,
  type PlainStatement,
  plainStatement,
  returningResult,
  rowsResult,
} from './values.js'

const REMOTE_PROTOCOL = 'ws'

interface StatementResult {
  readonly changes: number
  readonly lastInsertRowId: number | string
  readonly rows?: Record<string, unknown>[]
}

class RequestedRollback extends Error {
  constructor() {
    super('The caller rolled the transaction back')
    this.name = 'RequestedRollback'
  }
}

function closedClientError(): Error {
  return new Error('This Sirannon storage client is closed, so it executes no further statements')
}

function closedTransactionError(): Error {
  return new Error('This transaction has already committed or rolled back, so it executes no further statements')
}

function resultOf(statement: PlainStatement, result: StatementResult): SqliteResultSet {
  const shape = statementShape(statement.sql)
  if (!shape.returnsRows) return changesResult(result.changes, BigInt(result.lastInsertRowId))
  const rows = result.rows ?? []
  return shape.writes ? returningResult(rows) : rowsResult(rows)
}

async function runInTransaction(tx: RemoteTransaction, statement: PlainStatement): Promise<SqliteResultSet> {
  const shape = statementShape(statement.sql)
  if (shape.connectionTuning) return emptyResult()
  if (shape.returnsRows) {
    const rows = await tx.query<Record<string, unknown>>(statement.sql, statement.params)
    return shape.writes ? returningResult(rows) : rowsResult(rows)
  }
  const result = await tx.execute(statement.sql, statement.params)
  return changesResult(result.changes, BigInt(result.lastInsertRowId))
}

class RemoteSqliteTransaction implements SqliteTransaction {
  private finished = false

  constructor(
    private readonly tx: RemoteTransaction,
    private readonly finish: (commit: boolean) => Promise<void>,
  ) {}

  get closed(): boolean {
    return this.finished
  }

  async execute(statement: string | SqliteStatement): Promise<SqliteResultSet> {
    if (this.finished) throw closedTransactionError()
    return runInTransaction(this.tx, plainStatement(statement))
  }

  async commit(): Promise<void> {
    if (this.finished) throw closedTransactionError()
    this.finished = true
    await this.finish(true)
  }

  async rollback(): Promise<void> {
    if (this.finished) return
    this.finished = true
    await this.finish(false)
  }

  close(): void {
    if (this.finished) return
    this.finished = true
    this.finish(false).catch(() => {})
  }
}

function openTransaction(database: RemoteDatabase): Promise<SqliteTransaction> {
  return new Promise<SqliteTransaction>((resolveOpen, rejectOpen) => {
    const rollback = new RequestedRollback()
    let opened = false
    let decide: (commit: boolean) => void = () => {}
    const decision = new Promise<boolean>(resolve => {
      decide = resolve
    })
    const settled = database
      .transaction(async tx => {
        opened = true
        resolveOpen(new RemoteSqliteTransaction(tx, finish))
        if (!(await decision)) throw rollback
      })
      .catch((err: unknown) => {
        if (err !== rollback) throw err
      })
    settled.catch((err: unknown) => {
      if (!opened) rejectOpen(err)
    })
    function finish(commit: boolean): Promise<void> {
      decide(commit)
      return settled
    }
  })
}

class RemoteSqliteClient implements SqliteClient {
  readonly protocol = REMOTE_PROTOCOL
  private isClosed = false

  constructor(private readonly database: RemoteDatabase) {}

  get closed(): boolean {
    return this.isClosed
  }

  async execute(statement: string | SqliteStatement): Promise<SqliteResultSet> {
    this.assertOpen()
    const plain = plainStatement(statement)
    const shape = statementShape(plain.sql)
    if (shape.connectionTuning) return emptyResult()
    if (shape.returnsRows && !shape.writes) {
      return rowsResult(await this.database.query<Record<string, unknown>>(plain.sql, plain.params))
    }
    if (shape.returnsRows) {
      const [result] = await this.database.transaction([plain])
      return returningResult(result?.rows ?? [])
    }
    const result = await this.database.execute(plain.sql, plain.params)
    return changesResult(result.changes, BigInt(result.lastInsertRowId))
  }

  async batch(statements: Array<string | SqliteStatement>, _mode?: SqliteTransactionMode): Promise<SqliteResultSet[]> {
    this.assertOpen()
    const plain = statements.map(plainStatement)
    const sent = plain.filter(statement => !statementShape(statement.sql).connectionTuning)
    if (sent.length === 0) return plain.map(() => emptyResult())
    const results = await this.database.transaction(sent)
    let next = 0
    return plain.map(statement => {
      if (statementShape(statement.sql).connectionTuning) return emptyResult()
      const result = results[next++]
      if (result === undefined) throw new Error('The server returned fewer results than the batch has statements')
      return resultOf(statement, result)
    })
  }

  async transaction(_mode?: SqliteTransactionMode): Promise<SqliteTransaction> {
    this.assertOpen()
    return openTransaction(this.database)
  }

  close(): void {
    this.isClosed = true
  }

  private assertOpen(): void {
    if (this.isClosed) throw closedClientError()
  }
}

export function remoteSqliteClient(database: RemoteDatabase): SqliteClient {
  return new RemoteSqliteClient(database)
}
